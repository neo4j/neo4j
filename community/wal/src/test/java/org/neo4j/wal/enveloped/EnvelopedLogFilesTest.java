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
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.setMaxStackTraceElementsDisplayed;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;
import static org.neo4j.wal.entry.LogHeader.UNSPECIFIED_CREATION_TIME;
import static org.neo4j.wal.enveloped.LatestVersions.LATEST_KERNEL_VERSION;
import static org.neo4j.wal.enveloped.LogEnvelopeHeaderSerializerV10.OFFSET_CHECKSUM;
import static org.neo4j.wal.enveloped.LogsRepository.BASE_VERSION;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import org.eclipse.collections.impl.map.mutable.primitive.LongObjectHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.adversaries.CountingAdversary;
import org.neo4j.adversaries.MethodGuardedAdversary;
import org.neo4j.adversaries.fs.AdversarialFileSystemAbstraction;
import org.neo4j.configuration.DatabaseConfig;
import org.neo4j.internal.helpers.collection.LongRange;
import org.neo4j.internal.helpers.collection.Pair;
import org.neo4j.internal.nativeimpl.NativeAccessProvider;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.DelegatingFileSystemAbstraction;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.ReadPastEndException;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.fs.filename.SequentialFileNameHelper;
import org.neo4j.io.memory.HeapScopedBuffer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.LocalMemoryTracker;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.StoreIdentifier;
import org.neo4j.test.OtherThreadExecutor;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.time.FakeClock;
import org.neo4j.wal.AppendTransactionEvent;
import org.neo4j.wal.LogAppendEvent;
import org.neo4j.wal.LogFileCreateEvent;
import org.neo4j.wal.LogFileFlushEvent;
import org.neo4j.wal.LogForceEvent;
import org.neo4j.wal.LogForceWaitEvent;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogPositionMarker;
import org.neo4j.wal.LogTracers;
import org.neo4j.wal.StoreChannelNativeAccessor;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.entry.LogHeader;
import org.neo4j.wal.entry.LogHeaderReader;
import org.neo4j.wal.enveloped.LogEnvelopeHeader.EnvelopeType;
import org.neo4j.wal.pruning.ThresholdFactory;
import org.neo4j.wal.rotation.LogRotateEvent;
import org.neo4j.wal.rotation.LogRotation;

@TestDirectoryExtension
@RandomSupportExtension
class EnvelopedLogFilesTest {

    @Inject
    RandomSupport randomSupport;

    private static final String EIGHT_BYTES_MESSAGE = "message!";
    private static final StoreIdentifier STORE_IDENTIFIER = StoreIdentifier.newStoreIdentifier(12345);
    private static final StoreIdentifier OTHER_STORE_IDENTIFIER = StoreIdentifier.newStoreIdentifier(54321);
    public static final int writeBufferedBlocks = 2;
    private final int segmentBlockSize = 256;
    private final int totalSegments = 3;
    private final int totalFileDataSize = segmentBlockSize * (totalSegments - 1);
    private final FakeClock clock = new FakeClock();

    @Inject
    TestDirectory testDirectory;

    @Inject
    FileSystemAbstraction fs;

    private EnvelopedLogFiles envelopedLogFiles;

    private BaseLogHeaderFactory logHeaderFactory;

    private LogsRepository mirroringRepository;

    private LocalMemoryTracker memoryTracker;

    private static void writeData(EnvelopeWriteChannel writeChannel, byte[] data) throws IOException {
        writeData(writeChannel, data, -1);
    }

    private static void writeData(EnvelopeWriteChannel writeChannel, byte[] data, long term) throws IOException {
        writeChannel.beginChecksumForWriting();
        if (term >= 0) {
            writeChannel.putTerm(term);
        }
        writeChannel.putVersion(KernelVersion.V2026_01.version());
        writeChannel.putContentType(LogEnvelopeHeader.KERNEL_CONTENT_TYPE);
        writeChannel.put(data, data.length);
        writeChannel.endCurrentEntry();
    }

    /** Flips a payload byte of the single-envelope entry at {@code [start, end)} and re-seals its checksum. */
    private void rewriteEntryPayloadOnDisk(EnvelopeWriteChannel writeChannel, long start, long end) throws IOException {
        var serializer = LogEnvelopeHeader.envelopeHeaderSerializer(writeChannel.logFormat());
        var envelope = ByteBuffer.allocate((int) (end - start)).order(ByteOrder.LITTLE_ENDIAN);
        long version = mirroringRepository.logVersionsRange().to();
        try (var file = mirroringRepository.openReadChannel(version).channel()) {
            file.position(start).readAll(envelope);
        }
        int payloadByte = serializer.envelopeHeaderSize();
        envelope.put(payloadByte, (byte) (envelope.get(payloadByte) ^ 1));
        envelope.putInt(OFFSET_CHECKSUM, serializer.calculateChecksum(envelope, 0, envelope.capacity()));
        try (var file = mirroringRepository.openWriteChannel(version).channel()) {
            file.position(start).writeAll(envelope.clear());
        }
    }

    @BeforeEach
    void setUp() {
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
    }

    private void recreateEnvelopedLogFiles(KernelVersion kernelVersion) {
        recreateEnvelopedLogFiles(kernelVersion, LogTracers.NULL);
    }

    private void recreateEnvelopedLogFiles(KernelVersion kernelVersion, LogTracers logTracers) {
        recreateEnvelopedLogFiles(kernelVersion, logTracers, totalSegments);
    }

    private void recreateEnvelopedLogFiles(KernelVersion kernelVersion, LogTracers logTracers, int segmentsPerFile) {
        recreateEnvelopedLogFiles(kernelVersion, logTracers, fs, segmentsPerFile);
    }

    private void recreateEnvelopedLogFiles(
            KernelVersion kernelVersion, LogTracers logTracers, FileSystemAbstraction fileSystem, int segmentsPerFile) {
        recreateEnvelopedLogFiles(
                kernelVersion, logTracers, fileSystem, segmentsPerFile, new EnvelopedLogHeaderCacheImpl());
    }

    private void recreateEnvelopedLogFiles(
            KernelVersion kernelVersion,
            LogTracers logTracers,
            FileSystemAbstraction fileSystem,
            int segmentsPerFile,
            EnvelopedLogHeaderCache headerCache) {
        var baseFileName = "raft.log";
        var baseFolder = testDirectory.directory("logsFolder");
        var filesHelper = new SequentialFileNameHelper(baseFolder, baseFileName);
        mirroringRepository = new LogsRepository(fileSystem, filesHelper);
        memoryTracker = new LocalMemoryTracker();
        logHeaderFactory = new BaseLogHeaderFactory(
                new DatabaseConfig(DatabaseConfig.defaults()), kernelVersion, STORE_IDENTIFIER, clock);
        envelopedLogFiles = new EnvelopedLogFiles(
                mirroringRepository,
                logHeaderFactory,
                segmentBlockSize,
                writeBufferedBlocks,
                segmentsPerFile,
                memoryTracker,
                ThresholdFactory.PRUNE_ALL,
                new StoreChannelNativeAccessor(
                        fileSystem, NativeAccessProvider.getNativeAccess(), NullLogProvider.getInstance(), s -> {}),
                NullLogProvider.getInstance(),
                logTracers,
                headerCache);
    }

    @AfterEach
    void tearDown() throws Exception {
        envelopedLogFiles.close();
    }

    @Test
    void shouldFailOnGettingChannelBeforeInitialise() {
        assertThatExceptionOfType(IllegalStateException.class)
                .isThrownBy(() -> envelopedLogFiles.getLogFile().currentWriteChannel());
    }

    @Test
    void shouldFailOnLogFileStateBeforeInitialise() {
        var logFile = envelopedLogFiles.getLogFile();
        assertThatExceptionOfType(IllegalStateException.class).isThrownBy(logFile::getCurrentLogVersion);
        assertThatExceptionOfType(IllegalStateException.class).isThrownBy(logFile::getLastEntryAppendIndexInLogFiles);
    }

    @Test
    void shouldListLogFilesInVersionOrder() throws IOException {
        envelopedLogFiles.initialise();
        var logFile = envelopedLogFiles.getLogFile();
        logFile.forceRotate();
        logFile.forceRotate();

        var expected = new Path[] {
            mirroringRepository.pathFor(0), mirroringRepository.pathFor(1), mirroringRepository.pathFor(2)
        };
        assertThat(envelopedLogFiles.logFiles()).containsExactly(expected);
        assertThat(logFile.getMatchedFiles()).containsExactly(expected);
        assertThat(envelopedLogFiles.logFilesDirectory()).isEqualTo(testDirectory.directory("logsFolder"));
    }

    @Test
    void shouldRecogniseOnlyLogFilesAsLogFiles() throws IOException {
        envelopedLogFiles.initialise();

        assertThat(envelopedLogFiles.isLogFile(mirroringRepository.pathFor(0))).isTrue();
        assertThat(envelopedLogFiles.isLogFile(mirroringRepository.pathFor(17))).isTrue();
        assertThat(envelopedLogFiles.isLogFile(mirroringRepository.tempPath())).isFalse();
        assertThat(envelopedLogFiles.isLogFile(testDirectory.file("other.log.0")))
                .isFalse();
    }

    @Test
    void shouldMapBetweenVersionsAndFiles() throws IOException {
        envelopedLogFiles.initialise();
        var logFile = envelopedLogFiles.getLogFile();
        logFile.forceRotate();

        assertThat(logFile.getLogFileForVersion(1)).isEqualTo(mirroringRepository.pathFor(1));
        assertThat(logFile.getLogVersion(logFile.getLogFileForVersion(1))).isOne();
        assertThat(logFile.versionExists(0)).isTrue();
        assertThat(logFile.versionExists(1)).isTrue();
        assertThat(logFile.versionExists(2)).isFalse();
    }

    @Test
    void shouldTrackCurrentLogVersionAcrossRotations() throws IOException {
        envelopedLogFiles.initialise();
        var logFile = envelopedLogFiles.getLogFile();
        assertThat(logFile.getCurrentLogVersion()).isEqualTo(BASE_VERSION);

        logFile.forceRotate();
        assertThat(logFile.getCurrentLogVersion()).isEqualTo(BASE_VERSION + 1);
    }

    @Test
    void shouldReportLastAppendIndexMatchingInitialise() throws IOException {
        long initialIndex = envelopedLogFiles.initialise();
        var logFile = envelopedLogFiles.getLogFile();
        assertThat(logFile.getLastEntryAppendIndexInLogFiles()).isEqualTo(initialIndex);

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        writeData(logFile.currentWriteChannel(), data);
        writeData(logFile.currentWriteChannel(), data);
        logFile.currentWriteChannel().prepareForFlush().flush();
        assertThat(logFile.getLastEntryAppendIndexInLogFiles()).isEqualTo(initialIndex + 2);

        envelopedLogFiles.close();
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        long recoveredIndex = envelopedLogFiles.initialise();

        assertThat(recoveredIndex).isEqualTo(initialIndex + 2);
        assertThat(envelopedLogFiles.getLogFile().getLastEntryAppendIndexInLogFiles())
                .isEqualTo(recoveredIndex);
    }

    @Test
    void shouldCreateNewFileWhenInitialising() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        assertThat(mirroringRepository.isEmpty()).isFalse();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION);

        try (var reader = envelopedLogFiles.openReadChannel()) {
            assertThat(reader.getLogVersion()).isEqualTo(0);
            assertThat(reader.logHeader().getLogVersion()).isEqualTo(0);
        }
    }

    @Test
    void shouldPublishRotatedFileWithoutLeavingTempBehind() throws IOException {
        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        while (mirroringRepository.logVersionsRange().to() < BASE_VERSION + 1) {
            writeData(writeChannel, data);
        }
        writeChannel.prepareForFlush().flush();

        assertThat(mirroringRepository.logVersions(false)).contains(BASE_VERSION, BASE_VERSION + 1);
        // the new file was written to a temp name and atomically renamed into place
        assertThat(fs.fileExists(mirroringRepository.tempPath())).isFalse();

        var foundRotatedFile = false;
        try (var metadata = envelopedLogFiles.logFilesMetadata()) {
            while (metadata.next()) {
                if (metadata.get().version() == BASE_VERSION + 1) {
                    assertThat(metadata.get().logHeader().getLogVersion()).isEqualTo(BASE_VERSION + 1);
                    foundRotatedFile = true;
                }
            }
        }
        assertThat(foundRotatedFile).isTrue();
    }

    @Test
    void shouldDiscardStaleTempFileBeforeCreatingNewFile() throws IOException {
        envelopedLogFiles.initialise();

        // a crash left an unpublished stage file behind
        var staleTemp = mirroringRepository.createWriteChannelAt(mirroringRepository.tempPath(), BASE_VERSION + 1);
        staleTemp.channel().close();
        assertThat(fs.fileExists(mirroringRepository.tempPath())).isTrue();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        while (mirroringRepository.logVersionsRange().to() < BASE_VERSION + 1) {
            writeData(writeChannel, data);
        }
        writeChannel.prepareForFlush().flush();

        assertThat(mirroringRepository.logVersions(false)).contains(BASE_VERSION, BASE_VERSION + 1);
        assertThat(fs.fileExists(mirroringRepository.tempPath())).isFalse();
    }

    @Test
    void shouldReInitializeCorrectlyAfterRestart() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();
        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data);
        writeData(writeChannel, data);
        writeChannel.prepareForFlush().flush();

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        var latestLogIndex = envelopedLogFiles.initialise();

        // then
        assertThat(latestLogIndex).isOne();
    }

    @Test
    void shouldReInitializeCorrectlyAfterLogRotation() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();
        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        writeChannel.prepareForFlush().flush();

        envelopedLogFiles.getLogFile().forceRotate();
        writeData(writeChannel, data); // index 2
        writeData(writeChannel, data); // index 3
        writeChannel.prepareForFlush().flush();

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        var latestLogIndex = envelopedLogFiles.initialise();

        // then
        assertThat(latestLogIndex).isEqualTo(3);
    }

    @Test
    void shouldReInitializeCorrectlyIfAtLogBoundary() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();
        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        writeChannel.prepareForFlush().flush();

        envelopedLogFiles.getLogFile().forceRotate();
        writeChannel.prepareForFlush().flush();

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        var latestLogIndex = envelopedLogFiles.initialise();

        // then
        assertThat(latestLogIndex).isOne();
    }

    @Test
    void shouldReInitializeCorrectlyWhenLastEntrySpansMultipleFiles() throws IOException {
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var largeData = new byte[(int) (segmentBlockSize * ((2 * totalSegments) - 0.5))];

        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        writeData(writeChannel, smallData); // index 0
        writeData(writeChannel, largeData); // index 1
        writeData(writeChannel, largeData); // index 2
        writeData(writeChannel, smallData); // index 3
        writeData(writeChannel, largeData); // index 4
        writeChannel.prepareForFlush().flush();

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        var latestLogIndex = envelopedLogFiles.initialise();

        // then
        assertThat(latestLogIndex).isEqualTo(4);
    }

    @Test
    void shouldReInitializeCorrectlyWithPreallocatedFiles() throws IOException {
        // given - preallocated file
        writePseudoPreallocatedFile(0);

        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        writeData(writeChannel, data); // index 2
        writeChannel.prepareForFlush().flush();
        envelopedLogFiles.close();

        // Plus one more preallocated file following first
        writePseudoPreallocatedFile(1);

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        var latestLogIndex = envelopedLogFiles.initialise();

        // then
        assertThat(latestLogIndex).isEqualTo(2);
    }

    @Test
    void shouldWriteAndReadData() throws IOException {
        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data);
        writeChannel.prepareForFlush().flush();

        var readData = new byte[data.length];
        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            envelopeReadChannel.alignWithStartEntry();
            envelopeReadChannel.get(readData, readData.length);
        }
        assertThat(data).isEqualTo(readData);
    }

    @Test
    void shouldReadCorrectlyFromFileStartingWithNotANewEnvelope() throws IOException {
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var largeData = new byte[(int) (segmentBlockSize * (totalSegments - 0.5))];

        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        writeData(writeChannel, largeData); // will cause rotation
        writeData(writeChannel, smallData); // first entry in new file
        writeChannel.prepareForFlush().flush();

        var readData = new byte[smallData.length];
        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel(1)) {
            envelopeReadChannel.alignWithStartEntry();
            envelopeReadChannel.get(readData, readData.length);
        }
        assertThat(smallData).isEqualTo(readData);
    }

    @Test
    void shouldReadCorrectlyFromFileContainingEntrySpanningMultipleFiles() throws IOException {
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var largeData = new byte[(int) (segmentBlockSize * ((2 * totalSegments) - 0.5))];

        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        writeData(writeChannel, largeData);
        writeData(writeChannel, smallData);
        writeChannel.prepareForFlush().flush();

        var readData = new byte[smallData.length];
        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel(1)) {
            envelopeReadChannel.alignWithStartEntry();
            envelopeReadChannel.get(readData, readData.length);
        }
        assertThat(smallData).isEqualTo(readData);
    }

    @Test
    void shouldHandlePreAllocatedFileWhenOpeningReadChannel() throws IOException {

        var baseData = new byte[segmentBlockSize / 3];

        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        int maxIndex = 0;
        while (mirroringRepository.logVersionsRange().to() < 10) {
            baseData[0] = (byte) maxIndex++; // set unique data index
            writeData(writeChannel, baseData);
        }
        writeChannel.prepareForFlush().flush();
        // rollback by one as new logic won't create a new file until it has to
        // Subsequent logic will overwrite that last envelope/file
        --maxIndex;
        // create pre-allocated files
        for (int i = 10; i < 20; i++) {
            try (var channel = mirroringRepository.createWriteChannel(i).channel()) {
                var zeros = ByteBuffer.wrap(new byte[segmentBlockSize]);
                for (int j = 0; j < totalSegments; ++j) {
                    channel.writeAll(zeros);
                    zeros.position(0);
                }
                channel.flush();
            }
        }

        for (int i = 0; i < maxIndex; i++) {
            try (var readChannel = envelopedLogFiles.openReadChannel(i)) {
                var currentLogHeader = readChannel.logHeader();
                var readData = new byte[baseData.length];
                while (readChannel.entryIndex() != i) {
                    readChannel.goToNextEntry();
                }
                readChannel.get(readData, readData.length);
                // assert it did not switch file
                assertThat(currentLogHeader).isEqualTo(readChannel.logHeader());
                // and that we found the expected entry
                assertThat(readData[0]).isEqualTo((byte) i);
            }
        }
    }

    @Test
    void shouldHandleOnlyPreAllocatedFilesWithLogHeaderMetadata() throws IOException {
        // Start on a preallocated file
        writePseudoPreallocatedFile(0);

        envelopedLogFiles.initialise();

        // append an extra preallocated file now that first file has a header
        writePseudoPreallocatedFile(1);

        var itr = envelopedLogFiles.logFilesMetadata();
        // envelopedLogFiles.initialise() will write a header to the first file
        assertThat(itr.next()).isTrue();
        var logHeaderMetadata = itr.get();
        assertThat(logHeaderMetadata.logHeader().getLastAppendIndex()).isEqualTo(-1);
        assertThat(logHeaderMetadata.version()).isZero();

        // the next file exits but is an empty pre-allocatd file and should be ignore
        assertThat(itr.next()).isFalse();
    }

    @Test
    void shouldHandleOnlyPreAllocatedFile() throws IOException {
        writePseudoPreallocatedFile(0);

        envelopedLogFiles.initialise();
        assertThat(envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex())
                .isEqualTo(-1);
        byte[] data = {1, 2, 3};
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();
        try (EnvelopeReadChannel channel = envelopedLogFiles.openReadChannel()) {
            readData(data, channel, 0);
        }
    }

    @Test
    void shouldRotateWhenWritingMoreThanFileSize() throws IOException {
        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var totalMessages = writeManyMessages(data);

        assertThat(mirroringRepository.logVersions(false)).hasSizeGreaterThan(2);

        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            for (int i = 0; i < totalMessages; i++) {
                var readData = new byte[data.length];
                envelopeReadChannel.get(readData, readData.length);
                assertThat(data).isEqualTo(readData);
            }
        }
    }

    @Test
    void shouldRotateWithCorrectHeaderState() throws IOException {
        envelopedLogFiles.initialise();

        int dataSize = segmentBlockSize
                - envelopedLogFiles.getLogFile().currentWriteChannel().envelopeHeaderSize()
                - 4;
        var data = new byte[dataSize];
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data, 0); // file 1
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data, 1); // file 1
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data, 2); // file 2
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            envelopeReadChannel.alignWithStartEntry();
            var firstHeader = envelopeReadChannel.logHeader();
            envelopeReadChannel.goToNextEntry();
            assertThat(firstHeader.getLogVersion()).isEqualTo(envelopeReadChannel.getLogVersion());
            assertThat(envelopeReadChannel.entryIndex()).isOne();

            envelopeReadChannel.goToNextEntry();
            var secondHeader = envelopeReadChannel.logHeader();
            assertThat(envelopeReadChannel.entryIndex()).isEqualTo(2);
            assertThat(secondHeader.getLogVersion()).isEqualTo(firstHeader.getLogVersion() + 1);

            assertThat(secondHeader.getLastAppendIndex()).isOne();
            assertThat(secondHeader.getLastTerm()).isOne();
        }
    }

    @Test
    void shouldReturnNullIfNoFileMatches() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        assertThat(mirroringRepository.isEmpty()).isFalse();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION);

        try (var reader = envelopedLogFiles.openReadChannel(-5)) {
            assertThat(reader).isNull();
        }
    }

    @Test
    void shouldSetCorrectLogIndexInHeader() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();
        envelopedLogFiles.initialise();

        var largeMessage = new byte[segmentBlockSize];
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, largeMessage); // 0, start in v0, end in v1
        writeData(writeChannel, largeMessage); // 1, start in v1, end in v2
        writeData(writeChannel, largeMessage); // 2, start in v2, end in v3
        writeData(writeChannel, largeMessage); // 3  start in v3, end in v4
        writeChannel.prepareForFlush().flush();

        try (var reader = envelopedLogFiles.openReadChannel()) {
            reader.alignWithStartEntry();
            assertThat(reader.entryIndex()).isZero(); // points to first entry
            LogHeader currentLogHeader = null;
            for (int i = 0; i < 3; i++) {
                assertThat(reader.entryIndex()).isEqualTo(i);
                var logHeader = reader.logHeader();
                if (logHeader != currentLogHeader) {
                    currentLogHeader = logHeader;
                    int expectedPrevIndex = i - 1;
                    assertThat(logHeader).matches(metadata -> metadata.getLastAppendIndex() == expectedPrevIndex);
                }
                reader.goToNextEntry();
            }
        }
    }

    @Test
    void shouldOpenLowestExistingFile() throws IOException {
        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        writeManyMessages(data);

        assertThat(mirroringRepository.logVersions(false)).hasSizeGreaterThan(2);

        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            assertThat(envelopeReadChannel.getLogVersion()).isZero();
        }

        envelopedLogFiles.deleteLogFilesTo(2);

        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            assertThat(envelopeReadChannel.getLogVersion()).isEqualTo(3);
        }
    }

    @Test
    void shouldNotPruneLogFilesContainingEntriesNotToPrune() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes();
        var largeData = new byte[totalFileDataSize / 2];
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData); // spills over to next file
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        assertThat(mirroringRepository.isEmpty()).isFalse();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION, BASE_VERSION + 1);

        // 1 is completed in first file, so we expect it to be removed
        assertThat(envelopedLogFiles.prune(2)).isOne();

        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION + 1);

        try (var reader = envelopedLogFiles.openReadChannel()) {
            reader.alignWithStartEntry();
            for (int i = 2; i < 4; i++) {
                var readData = new byte[data.length];
                reader.read(ByteBuffer.wrap(readData));
                assertThat(readData).containsExactly(data);
                assertThat(reader.entryIndex()).isEqualTo(i);
            }
        }
    }

    @Test
    void shouldNotPruneCurrentFileIfIndexIsSamesAsAhead() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes();
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        assertThat(mirroringRepository.isEmpty()).isFalse();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION);

        assertThat(envelopedLogFiles.prune(
                        envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex()))
                .isEqualTo(-1);

        try (var reader = envelopedLogFiles.openReadChannel()) {
            for (int i = 0; i < 3; i++) {
                var readData = new byte[data.length];
                reader.read(ByteBuffer.wrap(readData));
                assertThat(readData).containsExactly(data);
                assertThat(reader.entryIndex()).isEqualTo(i);
            }
        }
    }

    @Test
    void shouldNotPruneFilesIfStrategyDoesNotAllow() throws IOException {
        envelopedLogFiles.setPruneThreshold(ThresholdFactory.KEEP_ALL);
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes();
        var largeData = new byte[totalFileDataSize / 2];
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData); // spills over to next file
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        assertThat(mirroringRepository.isEmpty()).isFalse();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION, BASE_VERSION + 1);

        assertThat(envelopedLogFiles.prune(3)).isEqualTo(-1);
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION, BASE_VERSION + 1);
    }

    @Test
    void shouldPruneFileIfStrategyDoesAllow() throws IOException {
        envelopedLogFiles.setPruneThreshold(ThresholdFactory.PRUNE_ALL);
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes();
        var largeData = new byte[totalFileDataSize / 2];
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData); // spills over to next file
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        assertThat(mirroringRepository.isEmpty()).isFalse();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION, BASE_VERSION + 1);

        assertThat(envelopedLogFiles.prune(3)).isOne();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION + 1);
    }

    @Test
    void shouldNotPruneLogFiles() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes();
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        assertThat(mirroringRepository.isEmpty()).isFalse();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION);

        assertThat(envelopedLogFiles.prune(1)).isEqualTo(-1);

        try (var reader = envelopedLogFiles.openReadChannel()) {
            for (int i = 0; i < 3; i++) {
                var readData = new byte[data.length];
                reader.read(ByteBuffer.wrap(readData));
                assertThat(readData).containsExactly(data);
                assertThat(reader.entryIndex()).isEqualTo(i);
            }
        }
    }

    @Test
    void shouldNotPruneAgain() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes();
        var largeData = new byte[totalFileDataSize / 2];
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData); // spills over to next file
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        assertThat(mirroringRepository.isEmpty()).isFalse();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION, BASE_VERSION + 1);

        // 1 is completed in first file, so we expect it to be removed
        assertThat(envelopedLogFiles.prune(2)).isOne();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION + 1);
        assertThat(envelopedLogFiles.prune(2)).isEqualTo(-1);
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION + 1);
    }

    @Test
    void shouldNotNotThrowOnAlreadyPrunedIndex() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes();
        var largeData = new byte[totalFileDataSize / 2];
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData); // spills over to next file
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        assertThat(mirroringRepository.isEmpty()).isFalse();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION, BASE_VERSION + 1);

        // 1 is completed in first file, so we expect it to be removed
        assertThat(envelopedLogFiles.prune(2)).isOne();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION + 1);
        assertThat(envelopedLogFiles.prune(0)).isEqualTo(-1);
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION + 1);
    }

    @Test
    void shouldTruncateAndSetCorrectChecksum() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes();
        var largeData = new byte[totalFileDataSize - 20];
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), largeData);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        try (var reader = envelopedLogFiles.openReadChannel()) {
            for (int i = 0; i < 2; i++) {
                readData(largeData, reader, i);
            }
        }

        envelopedLogFiles.truncate(1);

        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        try (var reader = envelopedLogFiles.openReadChannel()) {
            readData(largeData, reader, 0);
            for (int i = 1; i < 4; i++) {
                readData(data, reader, i);
            }
        }
    }

    private static void readData(byte[] expectedData, EnvelopeReadChannel reader, int expectedIndex)
            throws IOException {
        var readData = new byte[expectedData.length];
        reader.read(ByteBuffer.wrap(readData));
        assertThat(readData).isEqualTo(expectedData);
        assertThat(reader.entryIndex()).isEqualTo(expectedIndex);
    }

    @Test
    void shouldTruncateEntries() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var messagesBefore = new String[] {"beforeTruncate1", "beforeTruncate2", "beforeTruncate3"};
        var messagesAfter = new String[] {"afterTruncate1", "afterTruncate2"};
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, messagesBefore[0].getBytes(), 0);
        writeData(writeChannel, messagesBefore[1].getBytes(), 1);
        writeData(writeChannel, messagesBefore[2].getBytes(), 2);
        writeChannel.prepareForFlush().flush();

        try (var reader = envelopedLogFiles.openReadChannel()) {
            for (int i = 0; i < 3; i++) {
                var message = messagesBefore[i];
                var readData = new byte[message.length()];
                reader.read(ByteBuffer.wrap(readData));
                assertThat(new String(readData)).isEqualTo(message);
                assertThat(reader.entryIndex()).isEqualTo(i);
            }
        }

        envelopedLogFiles.truncate(2);

        writeData(writeChannel, messagesAfter[0].getBytes(), writeChannel.currentTerm() + 1);
        writeData(writeChannel, messagesAfter[1].getBytes(), writeChannel.currentTerm() + 1);
        writeChannel.prepareForFlush().flush();

        try (var reader = envelopedLogFiles.openReadChannel()) {
            for (int i = 0; i < 2; i++) {
                var currentMessage = messagesBefore[i];
                var readData = new byte[currentMessage.length()];
                reader.read(ByteBuffer.wrap(readData));
                assertThat(new String(readData)).isEqualTo(currentMessage);
                assertThat(reader.entryIndex()).isEqualTo(i);
                assertThat(reader.getTerm()).isEqualTo(i);
            }
            for (int i = 0; i < 2; i++) {
                var currentMessage = messagesAfter[i];
                var readData = new byte[currentMessage.length()];
                reader.read(ByteBuffer.wrap(readData));
                assertThat(new String(readData)).isEqualTo(currentMessage);
                assertThat(reader.entryIndex()).isEqualTo(i + 2);
                assertThat(reader.getTerm()).isEqualTo(i + 2);
            }
        }
    }

    /*
     * Contract relied upon by the raft binary log shipper: it streams the channels from
     * entryStreamChannels() lazily on the netty event loop, after the raft state machine has moved on.
     * Bytes visible through an already-open channel must therefore never change — a log file may
     * only be cut short (truncate) or unlinked (truncate/prune), never rewritten in place.
     */
    @Test
    void truncateMustNeverChangeBytesVisibleThroughOpenTransferChannels() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        var largeData = new byte[totalFileDataSize / 2];
        writeData(writeChannel, largeData, 0);
        writeData(writeChannel, largeData, 1);
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(), 2);
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(), 3);
        writeChannel.prepareForFlush().flush();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION, BASE_VERSION + 1);

        var transfer = envelopedLogFiles.entryStreamChannels(0, 3);
        try {
            var snapshots = snapshotAndRewind(transfer);
            var channels = transfer.storeChannels();
            assertThat(channels).hasSize(2);

            // Entry 1 lives in the first file: truncating there cuts the first file,
            // unlinks the second and rotates so the new entries land in a fresh file.
            envelopedLogFiles.truncate(1);
            var newWriteChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
            writeData(newWriteChannel, "newLeaderEntry1".getBytes(), 1);
            writeData(newWriteChannel, "newLeaderEntry2".getBytes(), 1);
            newWriteChannel.prepareForFlush().flush();

            var truncatedRead = readUntilEndOfFile(channels.get(0), snapshots.get(0).length);
            assertThat(truncatedRead.length)
                    .as("truncation is visible as a shortened file")
                    .isLessThan(snapshots.get(0).length);
            assertThat(truncatedRead)
                    .as("bytes before the truncation point are untouched")
                    .isEqualTo(Arrays.copyOf(snapshots.get(0), truncatedRead.length));

            var unlinkedRead = readUntilEndOfFile(channels.get(1), snapshots.get(1).length);
            assertThat(unlinkedRead)
                    .as("an unlinked file stays fully readable and unchanged through the open channel")
                    .isEqualTo(snapshots.get(1));
        } finally {
            IOUtils.closeAllSilently(transfer.storeChannels());
        }
    }

    @Test
    void pruneMustNeverChangeBytesVisibleThroughOpenTransferChannels() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        var largeData = new byte[totalFileDataSize / 2];
        writeData(writeChannel, largeData, 0);
        writeData(writeChannel, largeData, 1);
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(), 2);
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(), 3);
        writeChannel.prepareForFlush().flush();

        var transfer = envelopedLogFiles.entryStreamChannels(0, 3);
        try {
            var snapshots = snapshotAndRewind(transfer);
            var channels = transfer.storeChannels();
            assertThat(channels).hasSize(2);

            assertThat(envelopedLogFiles.prune(2)).isOne();
            assertThat(mirroringRepository.logVersions(false))
                    .as("the first file is gone from the repository")
                    .containsExactly(BASE_VERSION + 1);

            for (int i = 0; i < channels.size(); i++) {
                assertThat(readUntilEndOfFile(channels.get(i), snapshots.get(i).length))
                        .as("channel %d still reads its full, unchanged snapshot", i)
                        .isEqualTo(snapshots.get(i));
            }
        } finally {
            IOUtils.closeAllSilently(transfer.storeChannels());
        }
    }

    @Test
    void pruneShouldCloseExternalReadersOfPrunedFilesOnly() throws IOException {
        // given
        writeEntriesSpanningTwoFiles();

        // when
        try (var prunedFileReader = registerExternalReader(BASE_VERSION);
                var keptFileReader = registerExternalReader(BASE_VERSION + 1)) {
            // then
            assertThat(envelopedLogFiles.prune(2)).isOne();

            assertThat(prunedFileReader.isOpen())
                    .as("reader of pruned file is closed")
                    .isFalse();
            assertThat(keptFileReader.isOpen())
                    .as("reader of kept file is open")
                    .isTrue();
        }
    }

    @Test
    void pruneShouldNotCloseUnregisteredExternalReaders() throws IOException {
        // given
        writeEntriesSpanningTwoFiles();

        // when
        try (var reader = registerExternalReader(BASE_VERSION)) {
            envelopedLogFiles.getLogFile().unregisterExternalReader(BASE_VERSION, reader);

            // then
            assertThat(envelopedLogFiles.prune(2)).isOne();

            assertThat(reader.isOpen()).isTrue();
        }
    }

    @Test
    void terminateShouldForgetClosedExternalReaders() throws IOException {
        // given
        writeEntriesSpanningTwoFiles();
        var firstReader = registerExternalReader(BASE_VERSION);
        envelopedLogFiles.getLogFile().terminateExternalReaders(BASE_VERSION);
        assertThat(firstReader.isOpen()).isFalse();

        // when a new reader of the same version must not be closed on behalf of the already terminated one
        try (var secondReader = registerExternalReader(BASE_VERSION)) {
            envelopedLogFiles.getLogFile().unregisterExternalReader(BASE_VERSION, secondReader);
            envelopedLogFiles.getLogFile().terminateExternalReaders(BASE_VERSION);

            // then
            assertThat(secondReader.isOpen()).isTrue();
        }
    }

    @Test
    void skipShouldCloseExternalReadersOfDeletedFiles() throws IOException {
        // given
        writeEntriesSpanningTwoFiles();

        // when
        try (var firstReader = registerExternalReader(BASE_VERSION);
                var lastReader = registerExternalReader(BASE_VERSION + 1)) {
            envelopedLogFiles.getLogFile().skip(10, 0, 0, 0, 0, LATEST_KERNEL_VERSION, STORE_IDENTIFIER);

            // then
            assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION + 2);
            assertThat(firstReader.isOpen()).isFalse();
            assertThat(lastReader.isOpen()).isFalse();
        }
    }

    @Test
    void removeShouldCloseAllExternalReaders() throws IOException {
        // given
        writeEntriesSpanningTwoFiles();

        // when
        try (var firstReader = registerExternalReader(BASE_VERSION);
                var lastReader = registerExternalReader(BASE_VERSION + 1)) {
            envelopedLogFiles.remove();

            // then
            assertThat(mirroringRepository.isEmpty()).isTrue();
            assertThat(firstReader.isOpen()).isFalse();
            assertThat(lastReader.isOpen()).isFalse();
        }
    }

    @Test
    void pruneShouldWaitForPruneLock() throws Exception {
        // given
        writeEntriesSpanningTwoFiles();
        var pruneLock = (ReentrantLock) envelopedLogFiles.pruneLock();
        try (var t2 = new OtherThreadExecutor("prune")) {
            // when
            Future<Long> prune;
            pruneLock.lock();
            try {
                prune = t2.executeDontWait(() -> envelopedLogFiles.prune(2));
                long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
                while (!pruneLock.hasQueuedThreads()) {
                    assertThat(System.nanoTime()).as("prune reached the lock").isLessThan(deadline);
                    Thread.onSpinWait();
                }

                assertThat(mirroringRepository.logVersions(false))
                        .as("nothing is pruned while the lock is held")
                        .containsExactly(BASE_VERSION, BASE_VERSION + 1);
            } finally {
                pruneLock.unlock();
            }

            // then
            assertThat(prune.get(1, TimeUnit.MINUTES)).isOne();
            assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION + 1);
        }
    }

    private void writeEntriesSpanningTwoFiles() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        var largeData = new byte[totalFileDataSize / 2];
        writeData(writeChannel, largeData, 0);
        writeData(writeChannel, largeData, 1);
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(), 2);
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(), 3);
        writeChannel.prepareForFlush().flush();
        assertThat(mirroringRepository.logVersions(false)).containsExactly(BASE_VERSION, BASE_VERSION + 1);
    }

    private StoreChannel registerExternalReader(long version) throws IOException {
        var channel = mirroringRepository.openReadChannel(version).channel();
        envelopedLogFiles.getLogFile().registerExternalReaders(LongObjectHashMap.newWithKeysValues(version, channel));
        return channel;
    }

    private static List<byte[]> snapshotAndRewind(StoreChannelsForTransfer transfer) throws IOException {
        var snapshots = new ArrayList<byte[]>();
        var channels = transfer.storeChannels();
        for (int i = 0; i < channels.size(); i++) {
            var channel = channels.get(i);
            var start = channel.position();
            var end = i == channels.size() - 1 ? transfer.toPosition() : channel.size();
            var buffer = ByteBuffer.allocate(Math.toIntExact(end - start));
            while (buffer.hasRemaining() && channel.read(buffer) >= 0) {
                // keep reading
            }
            assertThat(buffer.hasRemaining()).isFalse();
            snapshots.add(buffer.array());
            channel.position(start);
        }
        return snapshots;
    }

    private static byte[] readUntilEndOfFile(StoreChannel channel, int maxBytes) throws IOException {
        var buffer = ByteBuffer.allocate(maxBytes);
        while (buffer.hasRemaining() && channel.read(buffer) >= 0) {
            // keep reading
        }
        return Arrays.copyOf(buffer.array(), buffer.position());
    }

    @Test
    void shouldTruncateAll() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();

        envelopedLogFiles.initialise();

        var message1 = "one";
        var message2 = "two";
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, message1.getBytes());
        writeData(writeChannel, message1.getBytes());
        writeData(writeChannel, message1.getBytes());
        writeChannel.prepareForFlush().flush();

        envelopedLogFiles.truncate(0);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        writeData(writeChannel, message2.getBytes());
        writeChannel.prepareForFlush().flush();

        try (var reader = envelopedLogFiles.openReadChannel()) {
            var readData = new byte[message2.length()];
            reader.read(ByteBuffer.wrap(readData));
            assertThat(new String(readData)).isEqualTo(message2);
            assertThat(reader.entryIndex()).isZero();
        }
    }

    @Test
    void truncateAcrossUpgradeBoundarySetsHeaderFactoryBackToPreviousVersion() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, "one".getBytes(), 0);
        writeData(writeChannel, "two".getBytes(), 1);
        writeChannel.prepareForFlush().flush();
        rotateForUpgradeTo(KernelVersion.GLORIOUS_FUTURE);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, "three".getBytes(), 2);
        writeChannel.prepareForFlush().flush();
        assertThat(logHeaderFactory.getCurrentDatabaseVersion()).isEqualTo(KernelVersion.GLORIOUS_FUTURE);

        envelopedLogFiles.truncate(1);

        assertThat(logHeaderFactory.getCurrentDatabaseVersion()).isEqualTo(LatestVersions.LATEST_KERNEL_VERSION);
        // truncation always rotates; the fresh file's header proves the version was rolled back before that rotation
        var landingFileVersion =
                envelopedLogFiles.getLogFile().currentWriteLogPosition().getLogVersion();
        assertThat(headerVersion(landingFileVersion)).isEqualTo(LatestVersions.LATEST_KERNEL_VERSION);
    }

    @Test
    void truncateToFirstEntryAfterUpgradeStaysInTheNewVersionFile() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, "one".getBytes(), 0);
        writeData(writeChannel, "two".getBytes(), 1);
        writeChannel.prepareForFlush().flush();
        rotateForUpgradeTo(KernelVersion.GLORIOUS_FUTURE);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, "three".getBytes(), 2);
        writeData(writeChannel, "four".getBytes(), 3);
        writeChannel.prepareForFlush().flush();

        envelopedLogFiles.truncate(2);

        assertThat(logHeaderFactory.getCurrentDatabaseVersion()).isEqualTo(KernelVersion.GLORIOUS_FUTURE);
        var landingFileVersion =
                envelopedLogFiles.getLogFile().currentWriteLogPosition().getLogVersion();
        assertThat(headerVersion(landingFileVersion)).isEqualTo(KernelVersion.GLORIOUS_FUTURE);

        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, "replacement".getBytes(), 2);
        writeChannel.prepareForFlush().flush();
        try (var reader = envelopedLogFiles.openReadChannel()) {
            assertNextEntry(reader, "one", 0);
            assertNextEntry(reader, "two", 1);
            assertNextEntry(reader, "replacement", 2);
        }
    }

    @Test
    void initialiseSetsHeaderFactoryVersionFromTailFileHeader() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, "one".getBytes(), 0);
        writeChannel.prepareForFlush().flush();
        rotateForUpgradeTo(KernelVersion.GLORIOUS_FUTURE);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, "two".getBytes(), 1);
        writeChannel.prepareForFlush().flush();
        envelopedLogFiles.close();

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        envelopedLogFiles.initialise();

        assertThat(logHeaderFactory.getCurrentDatabaseVersion()).isEqualTo(KernelVersion.GLORIOUS_FUTURE);
    }

    @Test
    void initialiseSetsHeaderFactoryVersionFromTheFileContainingTheLastEntry() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, "one".getBytes(), 0);
        writeChannel.prepareForFlush().flush();
        rotateForUpgradeTo(KernelVersion.GLORIOUS_FUTURE);
        envelopedLogFiles.close();

        // bootstrap and the newest (empty) file both say GLORIOUS_FUTURE; the last entry's file must win
        recreateEnvelopedLogFiles(KernelVersion.GLORIOUS_FUTURE);
        envelopedLogFiles.initialise();

        assertThat(logHeaderFactory.getCurrentDatabaseVersion()).isEqualTo(LatestVersions.LATEST_KERNEL_VERSION);
    }

    @Test
    void truncateToLastSafeEntrySetsHeaderFactoryVersionFromTheLandingFile() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, "one".getBytes(), 0);
        writeChannel.prepareForFlush().flush();
        rotateForUpgradeTo(KernelVersion.GLORIOUS_FUTURE);
        // a nonzero checksum with a ZERO envelope type reads as an incomplete entry, breaking the whole tail file
        var garbage = new byte[segmentBlockSize];
        garbage[0] = 1;
        envelopedLogFiles.getLogFile().currentWriteChannel().directPutAll(ByteBuffer.wrap(garbage), -1);

        envelopedLogFiles.getLogFile().truncateToLastSafeEntry(0);

        assertThat(logHeaderFactory.getCurrentDatabaseVersion()).isEqualTo(LatestVersions.LATEST_KERNEL_VERSION);
        var landingFileVersion =
                envelopedLogFiles.getLogFile().currentWriteLogPosition().getLogVersion();
        assertThat(headerVersion(landingFileVersion)).isEqualTo(LatestVersions.LATEST_KERNEL_VERSION);
    }

    private void rotateForUpgradeTo(KernelVersion version) throws IOException {
        logHeaderFactory.setVersion(version);
        envelopedLogFiles.getLogFile().forceRotate();
    }

    private KernelVersion headerVersion(long fileVersion) throws IOException {
        try (var metadata = envelopedLogFiles.logFilesMetadata()) {
            while (metadata.next()) {
                LogHeader header = metadata.get().logHeader();
                if (header.getLogVersion() == fileVersion) {
                    return header.getKernelVersion();
                }
            }
        }
        throw new AssertionError("No log file with version " + fileVersion);
    }

    private static void assertNextEntry(EnvelopeReadChannel reader, String message, long index) throws IOException {
        var readData = new byte[message.length()];
        reader.read(ByteBuffer.wrap(readData));
        assertThat(new String(readData)).isEqualTo(message);
        assertThat(reader.entryIndex()).isEqualTo(index);
    }

    @Test
    void shouldFailToTruncateEntriesThatHasBeenPruned() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();
        envelopedLogFiles.initialise();

        var largeMessage = new byte[segmentBlockSize / 2];
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, largeMessage);
        writeData(writeChannel, largeMessage);
        writeData(writeChannel, largeMessage);
        writeChannel.prepareForFlush().flush();

        envelopedLogFiles.deleteLogFilesTo(1);

        assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> envelopedLogFiles.truncate(1));
    }

    @Test
    void shouldTruncateEntriesSpanningOverMultipleFiles() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();
        envelopedLogFiles.initialise();

        var largeMessage = new byte[segmentBlockSize / 2];
        var message1 = "beforeTruncate";
        var message2 = "afterTruncate";
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, message1.getBytes());
        writeData(writeChannel, largeMessage);
        writeData(writeChannel, largeMessage);
        writeData(writeChannel, largeMessage);
        writeData(writeChannel, largeMessage);
        writeData(writeChannel, largeMessage);
        writeChannel.prepareForFlush().flush();

        envelopedLogFiles.truncate(1);

        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, message2.getBytes());
        writeChannel.prepareForFlush().flush();

        try (var reader = envelopedLogFiles.openReadChannel()) {
            var readData = new byte[message1.length()];
            reader.read(ByteBuffer.wrap(readData));
            assertThat(new String(readData)).isEqualTo(message1);
            assertThat(reader.entryIndex()).isZero();

            readData = new byte[message2.length()];
            reader.read(ByteBuffer.wrap(readData));
            assertThat(new String(readData)).isEqualTo(message2);
            assertThat(reader.entryIndex()).isOne();
        }
    }

    // Generate a wide range of message sizes to exercise corner cases
    private int shuffledMessageSize(int index) {
        return 1 + ((97 * index) % (3 * segmentBlockSize));
    }

    @Test
    void positionsShouldMatchWhenReadingAndWritingManyPacketSizes() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();
        envelopedLogFiles.initialise();

        final var N = 1000;
        var positions = new ArrayList<Pair<Long, Long>>();
        try (var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel()) {
            for (int count = 0; count < N; ++count) {
                var messageSize = shuffledMessageSize(count);
                var data = new byte[messageSize];
                data[0] = (byte) (count & 0xFF);
                data[messageSize - 1] = data[0];
                writeData(writeChannel, data);
                writeChannel.prepareForFlush().flush();
                positions.add(Pair.of(mirroringRepository.logVersionsRange().to(), writeChannel.position()));
            }
        }

        try (var reader = envelopedLogFiles.openReadChannel()) {
            for (int count = 0; count < N; ++count) {
                var messageSize = shuffledMessageSize(count);
                var readData = new byte[messageSize];
                reader.read(ByteBuffer.wrap(readData));
                assertThat(readData[0]).isEqualTo((byte) (count & 0xFF));
                assertThat(readData[messageSize - 1]).isEqualTo(readData[0]);
                var pos = Pair.of(reader.getLogVersion(), reader.position());
                assertThat(pos).isEqualTo(positions.get(count));
            }
        }
    }

    @Test
    void readPositionsShouldBeValidSeekPoints() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();
        envelopedLogFiles.initialise();
        final var N = 1000;
        try (var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel()) {
            for (int count = 0; count < N; ++count) {
                var messageSize = shuffledMessageSize(count);
                var data = new byte[messageSize];
                data[0] = (byte) (count & 0xFF);
                data[messageSize - 1] = data[0];
                writeData(writeChannel, data);
                writeChannel.prepareForFlush().flush();
            }
        }

        var positions = new ArrayList<Pair<Long, Long>>();
        positions.add(Pair.of(0L, (long) segmentBlockSize));
        try (var reader = envelopedLogFiles.openReadChannel()) {
            for (int count = 0; count < N; ++count) {
                var messageSize = shuffledMessageSize(count);
                var readData = new byte[messageSize];
                reader.read(ByteBuffer.wrap(readData));
                assertThat(readData[0]).isEqualTo((byte) (count & 0xFF));
                assertThat(readData[messageSize - 1]).isEqualTo(readData[0]);
                positions.add(Pair.of(reader.getLogVersion(), reader.position()));
            }
        }
        positions.removeLast();

        verifyReadingAtPositions(positions);
    }

    @Test
    void writePositionsShouldBeValidSeekPoints() throws IOException {
        assertThat(mirroringRepository.isEmpty()).isTrue();
        envelopedLogFiles.initialise();

        var positions = new ArrayList<Pair<Long, Long>>();
        positions.add(Pair.of(0L, (long) segmentBlockSize));
        final var N = 1000;
        try (var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel()) {
            for (int count = 0; count < N; ++count) {
                var messageSize = shuffledMessageSize(count);
                var data = new byte[messageSize];
                data[0] = (byte) (count & 0xFF);
                data[messageSize - 1] = data[0];
                writeData(writeChannel, data);
                writeChannel.prepareForFlush().flush();
                positions.add(Pair.of(mirroringRepository.logVersionsRange().to(), writeChannel.position()));
            }
        }
        positions.removeLast();

        verifyReadingAtPositions(positions);
    }

    @Test
    void shouldRemoveAllFiles() throws IOException {
        envelopedLogFiles.initialise();
        var envelopeWriteChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        for (int i = 0; i < totalSegments * 4; i++) {
            writeData(envelopeWriteChannel, new byte[segmentBlockSize]);
        }
        envelopeWriteChannel.prepareForFlush().flush();

        assertThat(mirroringRepository.logVersionsRange()).isEqualTo(LongRange.range(0, 7));

        envelopedLogFiles.remove();

        assertThat(mirroringRepository.isEmpty()).isTrue();
    }

    @Test
    void shouldSetCorrectChecksumOnSkip() throws Exception {
        envelopedLogFiles.initialise();
        var messageOne = new byte[randomSupport.nextInt(1, segmentBlockSize)];
        var messageTwo = new byte[randomSupport.nextInt(1, segmentBlockSize)];
        var messageThree = new byte[randomSupport.nextInt(1, segmentBlockSize)];

        // create the log
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, messageOne);
        writeData(writeChannel, messageTwo);
        writeData(writeChannel, messageThree);
        writeChannel.prepareForFlush().flush();

        var entryChecksums = new int[3];
        int offset;
        // read checksums and get the offset
        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            gotToEndOfNextEntry(envelopeReadChannel);
            entryChecksums[0] = envelopeReadChannel.getChecksum();

            gotToEndOfNextEntry(envelopeReadChannel);
            entryChecksums[1] = envelopeReadChannel.getChecksum();
            long position = envelopeReadChannel.goToNextEnvelope();
            offset = envelopeReadChannel.getSegmentOffset(position);

            if (!(envelopeReadChannel.payloadType == EnvelopeType.FULL
                    || envelopeReadChannel.payloadType == EnvelopeType.END)) {
                gotToEndOfNextEntry(envelopeReadChannel);
            }
            entryChecksums[2] = envelopeReadChannel.getChecksum();
        }

        // recreate the log
        envelopedLogFiles.remove();
        setUp();
        envelopedLogFiles.initialise();

        // simulated a joining member by skipping and writing the same entry
        envelopedLogFiles
                .getLogFile()
                .skip(1, entryChecksums[1], offset, -1, UNKNOWN_TX_ID, LATEST_KERNEL_VERSION, STORE_IDENTIFIER);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, messageThree);
        writeChannel.prepareForFlush().flush();

        // validate log tails are the same
        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            var logHeader = envelopeReadChannel.logHeader();
            var logHeaderChecksum = logHeader.getPreviousLogFileChecksum();
            assertThat(logHeaderChecksum).isEqualTo(entryChecksums[1]);
            gotToEndOfNextEntry(envelopeReadChannel);
            assertThat(envelopeReadChannel.getChecksum()).isEqualTo(entryChecksums[2]);
        }
    }

    @Test
    void shouldSetCorrectChecksumOnTruncate() throws Exception {
        envelopedLogFiles.initialise();
        var messageOne = new byte[randomSupport.nextInt(1, segmentBlockSize)];
        var messageTwo = new byte[randomSupport.nextInt(1, segmentBlockSize)];
        var messageThree = new byte[randomSupport.nextInt(1, segmentBlockSize)];
        var messageFour = new byte[randomSupport.nextInt(segmentBlockSize, segmentBlockSize * 3)];

        var messages = shuffledMessages(messageOne, messageTwo, messageThree, messageFour);

        // create the log
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, messages[0], 0);
        writeData(writeChannel, messages[1]);
        writeData(writeChannel, messages[2]);
        writeChannel.prepareForFlush().flush();

        var entryChecksums = new ArrayList<Integer>();
        // read checksums
        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            while (true) {
                try {
                    envelopeReadChannel.goToNextEnvelope();
                    entryChecksums.add(envelopeReadChannel.getChecksum());
                } catch (ReadPastEndException ignore) {
                    break;
                }
            }
        }

        // truncate log - should not impact the checksum chain
        var truncateAt = randomSupport.nextInt(0, 3);
        envelopedLogFiles.truncate(truncateAt);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        for (var i = truncateAt; i < messages.length; i++) {
            writeData(writeChannel, messages[i], 0);
        }
        writeChannel.prepareForFlush().flush();

        // validate logs are the same
        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            for (Integer entryChecksum : entryChecksums) {
                envelopeReadChannel.goToNextEnvelope();
                assertThat(envelopeReadChannel.getChecksum()).isEqualTo(entryChecksum);
            }
        }
    }

    @Test
    void shouldFindRangeForTransferAllEntries() throws IOException {
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var largeData = new byte[(int) (segmentBlockSize * ((2 * totalSegments) - 0.5))];

        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        writeData(writeChannel, smallData); // index 0
        writeData(writeChannel, largeData); // index 1
        writeData(writeChannel, largeData); // index 2
        writeData(writeChannel, smallData); // index 3
        writeData(writeChannel, largeData); // index 4
        writeChannel.prepareForFlush().flush();

        var storeChannels = envelopedLogFiles.entryStreamChannels(0, 4);
        try {

            assertThat(storeChannels.fromIndex()).isZero();
            assertThat(storeChannels.toIndex()).isEqualTo(4);
            assertThat(storeChannels.toPosition()).isEqualTo(writeChannel.position());
            assertThat(storeChannels.storeChannels()).hasSize(11);
            for (var storeChannel : storeChannels.storeChannels()) {
                assertThat(storeChannel.position()).isEqualTo(segmentBlockSize);
            }
        } finally {
            IOUtils.closeAllSilently(storeChannels.storeChannels());
        }
    }

    @Test
    void shouldFindIntermediateRangeForTransferWithToEntrySpanningManyFiles() throws IOException {
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var veryLargeData = new byte[segmentBlockSize * (totalSegments * 2 + 1)];

        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        writeData(writeChannel, smallData); // index 0
        writeData(writeChannel, smallData); // index 1
        writeChannel.prepareForFlush().flush();
        long endOfEntry1 = writeChannel.position();
        var metadata = envelopedLogFiles.logFilesMetadata();
        metadata.next();
        long entry2StartFileVersion = metadata.get().version();
        writeData(writeChannel, smallData); // index 2
        writeData(writeChannel, veryLargeData); // index 3
        writeData(writeChannel, smallData); // index 4
        writeData(writeChannel, veryLargeData); // index 5
        writeChannel.prepareForFlush().flush();
        long endOfEntry5 = writeChannel.position();
        metadata = envelopedLogFiles.logFilesMetadata(true);
        metadata.next();
        long entry5EndFileVersion = metadata.get().version();
        writeData(writeChannel, smallData); // index 6
        writeChannel.prepareForFlush().flush();

        // Processing is more complex when the "to" entry spans 3+ files, hence "to" is 5 here
        var storeChannels = envelopedLogFiles.entryStreamChannels(2, 5);
        try {
            assertThat(storeChannels.fromIndex()).isEqualTo(2);
            assertThat(storeChannels.toIndex()).isEqualTo(5);
            assertThat(storeChannels.toPosition()).isEqualTo(endOfEntry5);
            assertThat(storeChannels.storeChannels())
                    .hasSize((int) (entry5EndFileVersion - entry2StartFileVersion + 1));

            for (var i = 0; i < storeChannels.storeChannels().size(); i++) {
                var storeChannel = storeChannels.storeChannels().get(i);
                if (i == 0) {
                    // First channel should be positioned at index 0
                    assertThat(storeChannel.position()).isEqualTo(endOfEntry1);
                } else {
                    // Subsequent channels should be positioned after the log header
                    assertThat(storeChannel.position()).isEqualTo(segmentBlockSize);
                }
            }
        } finally {
            IOUtils.closeAllSilently(storeChannels.storeChannels());
        }
    }

    @Test
    void shouldFindRangeForTransferTail() throws IOException {
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var largeData = new byte[(int) (segmentBlockSize * ((2 * totalSegments) - 0.5))];

        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        writeData(writeChannel, smallData); // index 0
        writeData(writeChannel, largeData); // index 1
        writeData(writeChannel, largeData); // index 2
        writeData(writeChannel, smallData); // index 3
        writeData(writeChannel, largeData); // index 4
        writeChannel.prepareForFlush().flush();

        var storeChannels = envelopedLogFiles.entryStreamChannels(2, 4);
        try {

            assertThat(storeChannels.fromIndex()).isEqualTo(2);
            assertThat(storeChannels.toIndex()).isEqualTo(4);
            assertThat(storeChannels.toPosition()).isEqualTo(writeChannel.position());
            assertThat(storeChannels.storeChannels()).hasSize(8);
            assertThat(storeChannels.storeChannels().get(0).position()).isEqualTo(448);
            for (var i = 1; i < storeChannels.storeChannels().size(); i++) {
                assertThat(storeChannels.storeChannels().get(i).position()).isEqualTo(segmentBlockSize);
            }
        } finally {
            IOUtils.closeAllSilently(storeChannels.storeChannels());
        }
    }

    @Test
    void entryStreamChannelsShouldSkipLeadingStartOffsetOfTruncationCreatedFile() throws IOException {
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);

        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, smallData, 0); // index 0
        writeData(writeChannel, smallData, 0); // index 1
        writeData(writeChannel, smallData, 0); // index 2
        writeChannel.prepareForFlush().flush();

        // Cut mid-segment: the successor file opens with a START_OFFSET filler standing in for the bytes that
        // remained in this segment, so entries resume at the same intra-segment offset they continue from.
        long cutOffset = writeChannel.position() % segmentBlockSize;
        envelopedLogFiles.truncate(2);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, smallData, 1); // index 2, rewritten in the truncation-created file
        writeChannel.prepareForFlush().flush();
        cutOffset -= smallData.length + writeChannel.envelopeHeaderSize(); // entry 2 was cut too

        var entryStream = envelopedLogFiles.entryStreamChannels(0, 2);
        try {
            assertThat(entryStream.storeChannels()).hasSize(2);
            assertThat(entryStream.storeChannels().get(1).position()).isEqualTo(segmentBlockSize + cutOffset);
            assertThat(entryStream.segmentOffset(1)).isEqualTo((int) cutOffset);
            assertThat(entryStream.segmentOffset(0)).isZero();

            // Rewinding restores the physical layout: the filler is back in the delivered bytes
            entryStream.rewindFollowOnChannelsToSegmentStart();
            assertThat(entryStream.storeChannels().get(1).position()).isEqualTo(segmentBlockSize);
            assertThat(entryStream.segmentOffset(1)).isZero();
        } finally {
            IOUtils.closeAllSilently(entryStream.storeChannels());
        }
    }

    @Test
    void entryStreamChannelsShouldNotSkipEntryEnvelopesOfRotationCreatedFiles() throws IOException {
        // A boundary created by ordinary rotation carries no START_OFFSET filler: the entry stream is the
        // physical stream, and a real entry envelope must never be mistaken for a filler.
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var largeData = new byte[(int) (segmentBlockSize * ((2 * totalSegments) - 0.5))];

        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, smallData); // index 0
        writeData(writeChannel, largeData); // index 1
        writeData(writeChannel, largeData); // index 2
        writeChannel.prepareForFlush().flush();

        var entryStream = envelopedLogFiles.entryStreamChannels(0, 2);
        try {
            assertThat(entryStream.storeChannels()).hasSize(7);
            for (var i = 0; i < entryStream.storeChannels().size(); i++) {
                assertThat(entryStream.storeChannels().get(i).position()).isEqualTo(segmentBlockSize);
                assertThat(entryStream.segmentOffset(i)).isZero();
            }
        } finally {
            IOUtils.closeAllSilently(entryStream.storeChannels());
        }
    }

    @Test
    void shouldFindRangeForTransferHead() throws IOException {
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var largeData = new byte[(int) (segmentBlockSize * ((2 * totalSegments) - 0.5))];

        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        writeData(writeChannel, smallData); // index 0
        writeData(writeChannel, largeData); // index 1
        writeData(writeChannel, largeData); // index 2
        writeData(writeChannel, smallData); // index 3
        writeData(writeChannel, largeData); // index 4
        writeChannel.prepareForFlush().flush();

        var storeChannels = envelopedLogFiles.entryStreamChannels(0, 2);
        try {

            assertThat(storeChannels.fromIndex()).isZero();
            assertThat(storeChannels.toIndex()).isEqualTo(2);
            assertThat(storeChannels.toPosition()).isEqualTo(632);
            assertThat(storeChannels.storeChannels()).hasSize(7);
            for (var storeChannel : storeChannels.storeChannels()) {
                assertThat(storeChannel.position()).isEqualTo(segmentBlockSize);
            }
        } finally {
            IOUtils.closeAllSilently(storeChannels.storeChannels());
        }
    }

    @Test
    void shouldFindSingleElementRangeForTransfer() throws IOException {
        var smallData = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var largeData = new byte[(int) (segmentBlockSize * ((2 * totalSegments) - 0.5))];

        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        writeData(writeChannel, smallData); // index 0
        writeData(writeChannel, largeData); // index 1
        writeData(writeChannel, largeData); // index 2
        writeData(writeChannel, smallData); // index 3
        writeData(writeChannel, largeData); // index 4
        writeChannel.prepareForFlush().flush();

        var storeChannels = envelopedLogFiles.entryStreamChannels(3, 3);
        try {

            assertThat(storeChannels.fromIndex()).isEqualTo(3);
            assertThat(storeChannels.toIndex()).isEqualTo(3);
            assertThat(storeChannels.toPosition()).isEqualTo(679);
            assertThat(storeChannels.storeChannels()).hasSize(1);
            assertThat(storeChannels.storeChannels().get(0).position()).isEqualTo(632);
        } finally {
            IOUtils.closeAllSilently(storeChannels.storeChannels());
        }
    }

    @Test
    void everyRangeShouldStartAndEndWhereIndependentSeeksPutItsEntries() throws IOException {
        // Mixed sizes give multi-envelope entries, padded tails and entries spilling across files; 64 segments per
        // file also give long ranges within a single file
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION, LogTracers.NULL, 64);
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        int headerSize = writeChannel.envelopeHeaderSize();
        int[] sizes = {3, 13, 307, 1111};
        int entryCount = 120;
        for (int i = 0; i < entryCount; i++) {
            // Payloads unique per entry, so equal offsets in different files hold different bytes
            var payload = new byte[sizes[i % sizes.length]];
            Arrays.fill(payload, (byte) (i + 1));
            writeData(writeChannel, payload);
        }
        writeChannel.prepareForFlush().flush();
        var newestFirst = envelopedLogFiles.logFilesMetadata(true);
        newestFirst.next();
        assertThat(newestFirst.get().version()).isGreaterThanOrEqualTo(BASE_VERSION + 2);

        var mismatches = new ArrayList<String>();
        for (long from = 0; from < entryCount; from++) {
            LogPosition expectedFrom;
            try (var channel = envelopedLogFiles.openReadChannel(from)) {
                long offset = channel.goToEntry(from);
                expectedFrom = new LogPosition(channel.getLogVersion(), offset);
            }
            for (long to = from; to < entryCount; to++) {
                LogPosition expectedTo;
                try (var channel = envelopedLogFiles.openReadChannel(to)) {
                    channel.goToEntry(to);
                    long offset = channel.goToEndOfEntry().getByteOffset();
                    expectedTo = new LogPosition(channel.getLogVersion(), offset);
                }
                var transfer = envelopedLogFiles.entryStreamChannels(from, to);
                try {
                    var first = transfer.storeChannels().getFirst();
                    var last = transfer.storeChannels().getLast();
                    if (first.position() != expectedFrom.getByteOffset()
                            || transfer.toPosition() != expectedTo.getByteOffset()
                            || !Arrays.equals(
                                    bytesAt(first, first.position(), headerSize),
                                    fileBytesAt(expectedFrom, 0, headerSize))
                            || !Arrays.equals(
                                    bytesAt(last, transfer.toPosition() - 1, 1), fileBytesAt(expectedTo, -1, 1))) {
                        mismatches.add("[%d..%d] from %d, expected %s; to %d, expected %s"
                                .formatted(
                                        from, to, first.position(), expectedFrom, transfer.toPosition(), expectedTo));
                    }
                } finally {
                    IOUtils.closeAllSilently(transfer.storeChannels());
                }
            }
        }
        assertThat(mismatches).isEmpty();
    }

    @Test
    void nextEntryShouldStartWhereAnIndependentSeekPutsItWhereverThePreviousEnded() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        int headerSize = writeChannel.envelopeHeaderSize();
        // Fillers of every size move the probe's start across a segment. The probe opens with a long, which cannot
        // be split, so at a tail too short for it the first envelope is discarded and the entry starts a segment on.
        // Files hold two data segments, so entries also start in the file after the one the previous ended in.
        long entryCount = 0;
        for (int fillerSize = 1; fillerSize <= segmentBlockSize - headerSize; fillerSize++) {
            writeData(writeChannel, new byte[fillerSize]);
            writeEntryOpeningWithLong(writeChannel, entryCount + 1);
            entryCount += 2;
        }
        writeChannel.prepareForFlush().flush();

        var mismatches = new ArrayList<String>();
        boolean sawEndOnSegmentBoundary = false;
        boolean sawDiscardedFirstEnvelope = false;
        boolean sawStartInNextFile = false;
        for (long index = 1; index < entryCount; index++) {
            var previousEnd = seekEndOfEntry(index - 1);
            var expectedStart = seekStartOfEntry(index);
            var start =
                    envelopedLogFiles.startOfEntryAfter(new EntryEnd(index - 1, previousEnd, writeChannel.logFormat()));
            if (!expectedStart.equals(start)) {
                mismatches.add(
                        "%d: after %s started at %s, expected %s".formatted(index, previousEnd, start, expectedStart));
            }
            long tail = segmentBlockSize - previousEnd.getByteOffset() % segmentBlockSize;
            sawEndOnSegmentBoundary |= tail == segmentBlockSize;
            sawDiscardedFirstEnvelope |= index % 2 == 1 && tail > headerSize && tail < headerSize + Long.BYTES;
            sawStartInNextFile |= expectedStart.getLogVersion() > previousEnd.getLogVersion();
        }
        assertThat(mismatches).isEmpty();
        assertThat(sawEndOnSegmentBoundary).isTrue();
        assertThat(sawDiscardedFirstEnvelope).isTrue();
        assertThat(sawStartInNextFile).isTrue();
    }

    @Test
    void nextEntryShouldStartInTheFileAForcedRotationOpened() throws IOException {
        writeTwoEntriesThenOneInANewFile();

        assertThat(envelopedLogFiles.startOfEntryAfter(endOf(1))).isEqualTo(seekStartOfEntry(2));
    }

    @Test
    void nextEntryShouldBeFoundWithoutListingTheLogDirectory() throws IOException {
        var listings = new AtomicInteger();
        var countingFs = new DelegatingFileSystemAbstraction(fs) {
            @Override
            public Path[] listFiles(Path directory, DirectoryStream.Filter<Path> filter) throws IOException {
                listings.incrementAndGet();
                return super.listFiles(directory, filter);
            }
        };
        envelopedLogFiles.close();
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION, LogTracers.NULL, countingFs, totalSegments);
        writeTwoEntriesThenOneInANewFile();
        var endOfFirst = endOf(0);
        var endOfSecond = endOf(1);
        var startOfSecond = seekStartOfEntry(1);
        var startOfThird = seekStartOfEntry(2);
        int listingsBefore = listings.get();

        assertThat(envelopedLogFiles.startOfEntryAfter(endOfFirst)).isEqualTo(startOfSecond);
        assertThat(envelopedLogFiles.startOfEntryAfter(endOfSecond)).isEqualTo(startOfThird);
        assertThat(listings.get()).isEqualTo(listingsBefore);
    }

    @Test
    void nextEntryInANewFileShouldBeFoundWithoutAHeaderCache() throws IOException {
        envelopedLogFiles.close();
        recreateEnvelopedLogFiles(
                LatestVersions.LATEST_KERNEL_VERSION, LogTracers.NULL, fs, totalSegments, EnvelopedLogHeaderCache.NULL);
        writeTwoEntriesThenOneInANewFile();

        assertThat(envelopedLogFiles.startOfEntryAfter(endOf(1))).isEqualTo(seekStartOfEntry(2));
    }

    @Test
    void nextEntryShouldBeUnknownUntilItIsWritten() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, new byte[13]);
        writeData(writeChannel, new byte[13]);
        writeChannel.prepareForFlush().flush();
        var endOfLast = endOf(1);

        assertThat(envelopedLogFiles.startOfEntryAfter(endOfLast)).isNull();

        writePseudoPreallocatedTail(endOfLast.position.getLogVersion());

        assertThat(envelopedLogFiles.startOfEntryAfter(endOfLast)).isNull();
    }

    @Test
    void consecutiveRangesShouldContinueWhereThePreviousEnded() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        int[] sizes = {3, 13, 307, 1111};
        int entryCount = 60;
        for (int i = 0; i < entryCount; i++) {
            var payload = new byte[sizes[i % sizes.length]];
            Arrays.fill(payload, (byte) (i + 1));
            writeData(writeChannel, payload);
        }
        writeChannel.prepareForFlush().flush();

        EntryEnd previousEnd = null;
        var mismatches = new ArrayList<String>();
        for (long from = 0, to = 0; from < entryCount; from = to + 1, to = Math.min(entryCount - 1, from + 2)) {
            var transfer = envelopedLogFiles.entryStreamChannels(from, to, previousEnd, null);
            try {
                assertRangeMatchesIndependentSeeks(transfer, from, to, mismatches);
            } finally {
                IOUtils.closeAllSilently(transfer.storeChannels());
            }
            assertThat(transfer.end().index).isEqualTo(to);
            previousEnd = transfer.end();
        }
        assertThat(mismatches).isEmpty();
    }

    @Test
    void rangeShouldContinueFromTheGivenEndInsteadOfSearching() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        for (int i = 0; i < 10; i++) {
            writeData(writeChannel, new byte[3]);
        }
        writeChannel.prepareForFlush().flush();
        var endOfThree = endOf(3);
        var startOfFour = seekStartOfEntry(4);
        var endOfNine = endOf(9);
        var endsToCorrupt = new ArrayList<LogPosition>();
        for (int index = 0; index <= 3; index++) {
            endsToCorrupt.add(seekEndOfEntry(index));
        }

        // A search checksums every envelope from the segment start up to the entry; the forward read only reads
        // the entry's own header, so only a range that continues from the given end gets past these
        for (var end : endsToCorrupt) {
            corruptLastPayloadByte(end);
        }
        assertThatThrownBy(() -> seekStartOfEntry(4)).isInstanceOf(IOException.class);

        var transfer = envelopedLogFiles.entryStreamChannels(4, 9, endOfThree, endOfNine);
        try {
            assertThat(transfer.storeChannels().getFirst().position()).isEqualTo(startOfFour.getByteOffset());
        } finally {
            IOUtils.closeAllSilently(transfer.storeChannels());
        }
    }

    @Test
    void rangeShouldSearchForItsStartWhenTheGivenEndIsMisplaced() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        for (int i = 0; i < 10; i++) {
            writeData(writeChannel, new byte[13]);
        }
        writeChannel.prepareForFlush().flush();

        // Claims to be where entry 4 ends but is where entry 6 ends: a range that trusted it would start at entry 7
        var misplacedEnd = new EntryEnd(4, seekEndOfEntry(6), writeChannel.logFormat());
        var transfer = envelopedLogFiles.entryStreamChannels(5, 9, misplacedEnd, null);
        try {
            assertThat(transfer.storeChannels().getFirst().position())
                    .isEqualTo(seekStartOfEntry(5).getByteOffset());
        } finally {
            IOUtils.closeAllSilently(transfer.storeChannels());
        }
    }

    @Test
    void rangeShouldSearchForItsStartWhenTheGivenEndIsAnotherEntrys() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        for (int i = 0; i < 10; i++) {
            writeData(writeChannel, new byte[13]);
        }
        writeChannel.prepareForFlush().flush();

        // Entry 7 does start after where entry 6 ends, so only the index tells this range not to continue from it
        var transfer = envelopedLogFiles.entryStreamChannels(5, 9, endOf(6), null);
        try {
            assertThat(transfer.storeChannels().getFirst().position())
                    .isEqualTo(seekStartOfEntry(5).getByteOffset());
        } finally {
            IOUtils.closeAllSilently(transfer.storeChannels());
        }
    }

    @Test
    void nextEntryShouldBeUnknownWhenTheHeaderFoundContinuesAnEntry() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, new byte[3]);
        writeData(writeChannel, new byte[2 * segmentBlockSize]);
        writeChannel.prepareForFlush().flush();
        var startOfOne = seekStartOfEntry(1);
        var boundaryInsideOne = new LogPosition(
                startOfOne.getLogVersion(), (startOfOne.getByteOffset() / segmentBlockSize + 1) * segmentBlockSize);
        assertThat(boundaryInsideOne).isGreaterThan(startOfOne).isLessThan(seekEndOfEntry(1));

        assertThat(envelopedLogFiles.startOfEntryAfter(new EntryEnd(0, boundaryInsideOne, writeChannel.logFormat())))
                .isNull();
    }

    @Test
    void rangeShouldRejectAGivenEndBeforeItsStart() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        for (int i = 0; i < 10; i++) {
            writeData(writeChannel, new byte[13]);
        }
        writeChannel.prepareForFlush().flush();

        var endBeforeStart = new EntryEnd(9, seekEndOfEntry(3), writeChannel.logFormat());
        assertThatThrownBy(() -> envelopedLogFiles.entryStreamChannels(5, 9, null, endBeforeStart))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rangeShouldEndAtTheGivenEndInsteadOfSearching() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        for (int i = 0; i < 10; i++) {
            writeData(writeChannel, new byte[13]);
        }
        writeChannel.prepareForFlush().flush();

        // Claims to be where entry 9 ends but is where entry 7 ends: only a range that trusts it stops there
        var misplacedEnd = new EntryEnd(9, seekEndOfEntry(7), writeChannel.logFormat());
        var transfer = envelopedLogFiles.entryStreamChannels(5, 9, null, misplacedEnd);
        try {
            assertThat(transfer.toPosition()).isEqualTo(seekEndOfEntry(7).getByteOffset());
        } finally {
            IOUtils.closeAllSilently(transfer.storeChannels());
        }
    }

    @Test
    void rangeShouldSearchForItsEndWhenTheGivenEndIsAnotherEntrys() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        for (int i = 0; i < 10; i++) {
            writeData(writeChannel, new byte[13]);
        }
        writeChannel.prepareForFlush().flush();

        var transfer = envelopedLogFiles.entryStreamChannels(
                5, 8, null, new EntryEnd(9, seekEndOfEntry(9), writeChannel.logFormat()));
        try {
            assertThat(transfer.toPosition()).isEqualTo(seekEndOfEntry(8).getByteOffset());
        } finally {
            IOUtils.closeAllSilently(transfer.storeChannels());
        }
    }

    @Test
    void nextEntryShouldStartPastTheFillerOpeningAFileCreatedByTruncation() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        for (int i = 0; i < 10; i++) {
            writeData(writeChannel, new byte[13]);
        }
        writeChannel.prepareForFlush().flush();
        envelopedLogFiles.truncate(5);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        for (int i = 0; i < 5; i++) {
            writeData(writeChannel, new byte[307]);
        }
        writeChannel.prepareForFlush().flush();

        assertThat(seekStartOfEntry(5).getLogVersion())
                .isGreaterThan(seekEndOfEntry(4).getLogVersion());
        assertThat(envelopedLogFiles.startOfEntryAfter(endOf(4))).isEqualTo(seekStartOfEntry(5));
    }

    private void assertRangeMatchesIndependentSeeks(
            StoreChannelsForTransfer transfer, long from, long to, List<String> mismatches) throws IOException {
        var expectedFrom = seekStartOfEntry(from);
        var expectedTo = seekEndOfEntry(to);
        var headerSize = LogEnvelopeHeader.envelopeHeaderSerializer(
                        transfer.logFormats().getFirst())
                .envelopeHeaderSize();
        var first = transfer.storeChannels().getFirst();
        var last = transfer.storeChannels().getLast();
        if (first.position() != expectedFrom.getByteOffset()
                || transfer.toPosition() != expectedTo.getByteOffset()
                || !Arrays.equals(
                        bytesAt(first, first.position(), headerSize), fileBytesAt(expectedFrom, 0, headerSize))
                || !Arrays.equals(bytesAt(last, transfer.toPosition() - 1, 1), fileBytesAt(expectedTo, -1, 1))) {
            mismatches.add("[%d..%d] from %d, expected %s; to %d, expected %s"
                    .formatted(from, to, first.position(), expectedFrom, transfer.toPosition(), expectedTo));
        }
    }

    private static void writeEntryOpeningWithLong(EnvelopeWriteChannel writeChannel, long value) throws IOException {
        writeChannel.beginChecksumForWriting();
        writeChannel.putVersion(KernelVersion.V2026_01.version());
        writeChannel.putContentType(LogEnvelopeHeader.KERNEL_CONTENT_TYPE);
        writeChannel.putLong(value);
        writeChannel.put(new byte[] {1, 2, 3}, 3);
        writeChannel.endCurrentEntry();
    }

    private void writeTwoEntriesThenOneInANewFile() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, new byte[13]);
        writeData(writeChannel, new byte[13]);
        writeChannel.prepareForFlush().flush();
        // As at a version upgrade: the file is cut mid-segment, right after entry 1
        envelopedLogFiles.getLogFile().forceRotate();
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, new byte[13]);
        writeChannel.prepareForFlush().flush();
        assertThat(seekStartOfEntry(2).getLogVersion())
                .isGreaterThan(seekEndOfEntry(1).getLogVersion());
    }

    private LogPosition seekStartOfEntry(long index) throws IOException {
        try (var channel = envelopedLogFiles.openReadChannel(index)) {
            long offset = channel.goToEntry(index);
            return new LogPosition(channel.getLogVersion(), offset);
        }
    }

    private EntryEnd endOf(long index) throws IOException {
        return new EntryEnd(index, seekEndOfEntry(index), LogFormat.V11);
    }

    private LogPosition seekEndOfEntry(long index) throws IOException {
        try (var channel = envelopedLogFiles.openReadChannel(index)) {
            channel.goToEntry(index);
            long offset = channel.goToEndOfEntry().getByteOffset();
            return new LogPosition(channel.getLogVersion(), offset);
        }
    }

    private byte[] fileBytesAt(LogPosition position, long delta, int length) throws IOException {
        try (var context = mirroringRepository.openReadChannel(position.getLogVersion())) {
            return bytesAt(context.channel(), position.getByteOffset() + delta, length);
        }
    }

    private static byte[] bytesAt(StoreChannel channel, long position, int length) throws IOException {
        long transferPosition = channel.position();
        var buffer = ByteBuffer.allocate(length);
        channel.position(position);
        while (buffer.hasRemaining() && channel.read(buffer) > 0) {
            // keep reading until full or end of file
        }
        channel.position(transferPosition);
        return buffer.array();
    }

    @Test
    void shouldFailIfFromIsOutsideExistingRange() throws IOException {
        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, new byte[] {'a'});
        writeData(writeChannel, new byte[] {'b'});
        writeChannel.prepareForFlush().flush();

        assertThatThrownBy(() -> envelopedLogFiles.entryStreamChannels(2, 2)).isInstanceOf(ReadPastEndException.class);
    }

    @Test
    void shouldFailIfToIsOutsideExistingRange() throws IOException {
        envelopedLogFiles.initialise();

        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, new byte[] {'a'});
        writeData(writeChannel, new byte[] {'b'});
        writeChannel.prepareForFlush().flush();
        setMaxStackTraceElementsDisplayed(100);
        assertThatThrownBy(() -> envelopedLogFiles.entryStreamChannels(0, 3)).isInstanceOf(ReadPastEndException.class);
    }

    @Test
    void shouldFailIfToIsBehindFrom() {
        assertThatThrownBy(() -> envelopedLogFiles.entryStreamChannels(4, 3))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldAbortOnMissingFileInSequence() throws IOException {
        // create three initial files
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        while (mirroringRepository.logVersionsRange().to() < 2L) {
            writeData(writeChannel, data);
        }
        for (int i = 0; i < 3; i++) {
            writeData(writeChannel, data);
        }
        envelopedLogFiles.close();
        // remove a file in the sequence
        fs.deleteFile(mirroringRepository.pathFor(1L));

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThatThrownBy(() -> envelopedLogFiles.initialise())
                .isInstanceOf(InconsistentLogFilesException.class)
                .hasMessageContaining("Missing log file");
    }

    @Test
    void shouldAbortOnRenamedFileInSequence() throws IOException {
        // create three initial files
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        while (mirroringRepository.logVersionsRange().to() < 2L) {
            writeData(writeChannel, data);
        }
        for (int i = 0; i < 3; i++) {
            writeData(writeChannel, data);
        }
        envelopedLogFiles.close();
        // remove first file in the sequence and rename so header doesn't match
        fs.deleteFile(mirroringRepository.pathFor(0L));
        fs.renameFile(mirroringRepository.pathFor(1L), mirroringRepository.pathFor(0L));
        fs.renameFile(mirroringRepository.pathFor(2L), mirroringRepository.pathFor(1L));

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThatThrownBy(() -> envelopedLogFiles.initialise())
                .isInstanceOf(InconsistentLogFilesException.class)
                .hasMessageContaining("mismatched logVersion");
    }

    @Test
    void shouldAbortOnPreallocatedFileNotAtEnd() throws IOException {
        // create three initial files
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        while (mirroringRepository.logVersionsRange().to() < 2L) {
            writeData(writeChannel, data);
        }
        for (int i = 0; i < 3; i++) {
            writeData(writeChannel, data);
        }
        envelopedLogFiles.close();

        // zero out the middle file of the three
        try (var channel = mirroringRepository.createWriteChannel(1L).channel()) {
            var zeros = ByteBuffer.wrap(new byte[segmentBlockSize]);
            for (int i = 0; i < totalSegments; i++) {
                zeros.clear();
                channel.writeAll(zeros);
            }
        }

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThatThrownBy(() -> envelopedLogFiles.initialise())
                .isInstanceOf(InconsistentLogFilesException.class)
                .hasMessageContaining(
                        "has incomplete header, or is preallocated, but is not last in the log file sequence");
    }

    @Test
    void shouldAbortOnMultiplePreallocatedFiles() throws IOException {
        // create three initial files
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        while (mirroringRepository.logVersionsRange().to() < 2L) {
            writeData(writeChannel, data);
        }
        for (int i = 0; i < 3; i++) {
            writeData(writeChannel, data);
        }
        envelopedLogFiles.close();

        // Add two preallocated files following last log file
        for (int logVersion = 3; logVersion < 5; ++logVersion) {
            writePseudoPreallocatedFile(logVersion);
        }

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThatThrownBy(() -> envelopedLogFiles.initialise())
                .isInstanceOf(InconsistentLogFilesException.class)
                .hasMessageContaining(
                        "has incomplete header, or is preallocated, but is not last in the log file sequence");
    }

    private void writePseudoPreallocatedFile(int logVersion) throws IOException {
        try (var channel = mirroringRepository.createWriteChannel(logVersion).channel()) {
            var zeros = ByteBuffer.wrap(new byte[segmentBlockSize]);
            channel.writeAll(zeros);
            zeros.position(0);
            channel.writeAll(zeros);
            zeros.position(0);
            channel.writeAll(zeros);
            channel.flush();
        }
    }

    private void corruptLastPayloadByte(LogPosition endOfEntry) throws IOException {
        try (var channel = fs.write(mirroringRepository.pathFor(endOfEntry.getLogVersion()))) {
            channel.position(endOfEntry.getByteOffset() - 1);
            channel.writeAll(ByteBuffer.wrap(new byte[] {Byte.MAX_VALUE}));
        }
    }

    private void writePseudoPreallocatedTail(long logVersion) throws IOException {
        try (var channel = fs.write(mirroringRepository.pathFor(logVersion))) {
            channel.position(channel.size());
            channel.writeAll(ByteBuffer.allocate(2 * segmentBlockSize));
        }
    }

    @Test
    void shouldAbortOnOutOfOrderPreviousAppendIndex() throws IOException {
        // create three initial files
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        while (mirroringRepository.logVersionsRange().to() < 2L) {
            writeData(writeChannel, data);
        }
        for (int i = 0; i < 3; i++) {
            writeData(writeChannel, data);
        }
        LogHeader headerOfLastFile;
        try (var reader = envelopedLogFiles.openReadChannel(writeChannel.currentIndex())) {
            headerOfLastFile = reader.logHeader();
        }
        envelopedLogFiles.close();

        // mess with the last files header
        try (var channel = mirroringRepository.openWriteChannel(2L).channel()) {
            LogHeader newHeader = headerOfLastFile
                    .getLogFormatVersion()
                    .newHeader(
                            headerOfLastFile.getLogVersion(),
                            2, // out of order as previous file is on appendIndex 11
                            headerOfLastFile.getLastTerm(),
                            headerOfLastFile.getStoreIdentifier(),
                            segmentBlockSize,
                            headerOfLastFile.getPreviousLogFileChecksum(),
                            headerOfLastFile.getKernelVersion(),
                            UNSPECIFIED_CREATION_TIME,
                            headerOfLastFile.getPreviousFileMaxTxId());
            channel.position(0);
            LogFormat.writeLogHeader(channel, newHeader, EmptyMemoryTracker.INSTANCE);
        }

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThatThrownBy(() -> envelopedLogFiles.initialise())
                .isInstanceOf(InconsistentLogFilesException.class)
                .hasMessageContaining("has lower previousAppendIndex: 2 than previous file");
    }

    @Test
    void shouldAbortOnOutOfOrderPreviousTerm() throws IOException {
        // create three initial files
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        long term = 1L;
        while (mirroringRepository.logVersionsRange().to() < 2L) {
            writeChannel.putTerm(term++);
            writeData(writeChannel, data);
        }
        for (int i = 0; i < 3; i++) {
            writeChannel.putTerm(term++);
            writeData(writeChannel, data);
        }
        LogHeader headerOfLastFile;
        try (var reader = envelopedLogFiles.openReadChannel(writeChannel.currentIndex())) {
            headerOfLastFile = reader.logHeader();
        }
        envelopedLogFiles.close();

        // mess with the last files header
        try (var channel = mirroringRepository.openWriteChannel(2L).channel()) {
            LogHeader newHeader = headerOfLastFile
                    .getLogFormatVersion()
                    .newHeader(
                            headerOfLastFile.getLogVersion(),
                            headerOfLastFile.getLastTerm(), // out of order as previous file is on appendIndex 11
                            2L,
                            headerOfLastFile.getStoreIdentifier(),
                            segmentBlockSize,
                            headerOfLastFile.getPreviousLogFileChecksum(),
                            headerOfLastFile.getKernelVersion(),
                            UNSPECIFIED_CREATION_TIME,
                            headerOfLastFile.getPreviousFileMaxTxId());
            channel.position(0);
            LogFormat.writeLogHeader(channel, newHeader, EmptyMemoryTracker.INSTANCE);
        }

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThatThrownBy(() -> envelopedLogFiles.initialise())
                .isInstanceOf(InconsistentLogFilesException.class)
                .hasMessageContaining("has lower previousTerm: 2 than previous file");
    }

    @Test
    void shouldAbortOnNonEnvelopedFiles() throws IOException {
        // create a non enveloped log file
        try (var channel = mirroringRepository.createWriteChannel(0L).channel()) {
            LogHeader newHeader = LogFormat.V9.newHeader(
                    0L,
                    -1,
                    -1,
                    StoreIdentifier.UNKNOWN,
                    segmentBlockSize,
                    100,
                    KernelVersion.GLORIOUS_FUTURE,
                    UNSPECIFIED_CREATION_TIME,
                    UNKNOWN_TX_ID);
            channel.position(0);
            LogFormat.writeLogHeader(channel, newHeader, EmptyMemoryTracker.INSTANCE);
            var zeros = new byte[segmentBlockSize];
            channel.writeAll(ByteBuffer.wrap(zeros));
            channel.writeAll(ByteBuffer.wrap(zeros));
        }

        assertThatThrownBy(() -> envelopedLogFiles.initialise())
                .isInstanceOf(InconsistentLogFilesException.class)
                .hasMessageContaining("is not using Envelopes, but Merged Log mode requires them");
    }

    @Test
    void shouldAbortOnLogFormatDowngrade() throws IOException {
        // create three initial files on V11
        recreateEnvelopedLogFiles(KernelVersion.GLORIOUS_FUTURE);
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        long term = 1L;
        while (mirroringRepository.logVersionsRange().to() < 2L) {
            writeChannel.putTerm(term++);
            writeData(writeChannel, data);
        }
        for (int i = 0; i < 3; i++) {
            writeChannel.putTerm(term++);
            writeData(writeChannel, data);
        }
        LogHeader headerOfLastFile;
        try (var reader = envelopedLogFiles.openReadChannel(writeChannel.currentIndex())) {
            headerOfLastFile = reader.logHeader();
        }
        assertThat(headerOfLastFile.getLogFormatVersion().getVersionByte())
                .isGreaterThan(LogFormat.V10.getVersionByte());
        envelopedLogFiles.close();

        // mess with the last files header and make it V10
        try (var channel = mirroringRepository.openWriteChannel(2L).channel()) {
            LogHeader newHeader = LogFormat.V10.newHeader(
                    headerOfLastFile.getLogVersion(),
                    headerOfLastFile.getLastAppendIndex(),
                    headerOfLastFile.getLastTerm(),
                    // V10 needs a full storeId in its headers so use what we got in V11 and make a compatible one
                    StoreIdentifier.newStoreIdentifier(new StoreId(
                            0, headerOfLastFile.getStoreIdentifier().randomValueIdentifier(), "", "", 1, 1)),
                    segmentBlockSize,
                    headerOfLastFile.getPreviousLogFileChecksum(),
                    headerOfLastFile.getKernelVersion(),
                    UNSPECIFIED_CREATION_TIME,
                    headerOfLastFile.getPreviousFileMaxTxId());
            channel.position(0);
            LogFormat.writeLogHeader(channel, newHeader, EmptyMemoryTracker.INSTANCE);
        }

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThatThrownBy(() -> envelopedLogFiles.initialise())
                .isInstanceOf(InconsistentLogFilesException.class)
                .hasMessageContaining("uses LogFormat: V10 but previous file used higher LogFormat");
    }

    @Test
    void shouldAbortOnFileWithInvalidHeaders() throws IOException {
        // create a bad file
        try (var file = mirroringRepository.createWriteChannel(0)) {
            var testBytes = "This is not the log file you are looking for".getBytes(StandardCharsets.UTF_8);
            // Fill a couple of segments worth otherwise we might be regarded as a short preallocated file
            var gibberish = ByteBuffer.allocate(2 * segmentBlockSize);
            while (gibberish.hasRemaining()) {
                gibberish.put(testBytes, 0, Math.min(gibberish.remaining(), testBytes.length));
            }
            gibberish.flip();
            file.channel().writeAll(gibberish);
        }
        assertThatThrownBy(() -> envelopedLogFiles.initialise()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldAbortOnBadPreallocatedFile() throws IOException {
        // create three initial files
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        while (mirroringRepository.logVersionsRange().to() < 2L) {
            writeData(writeChannel, data);
        }
        for (int i = 0; i < 3; i++) {
            writeData(writeChannel, data);
        }
        envelopedLogFiles.close();

        // write a 'preallocated' file, but modify a later byte so that we regard it as corrupted
        try (var channel = mirroringRepository.createWriteChannel(3L).channel()) {
            var zeros = ByteBuffer.wrap(new byte[256]);
            channel.writeAll(zeros);
            channel.writeAll(zeros);
            channel.writeAll(zeros);
            channel.writeAll(zeros);
            channel.writeAll(zeros);
            channel.writeAll(zeros);
            var one = ByteBuffer.wrap(new byte[1]);
            one.put((byte) 1);
            one.flip();
            channel.writeAll(one, 1300);
            channel.flush();
        }

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThatThrownBy(() -> envelopedLogFiles.initialise()).isInstanceOf(IllegalStateException.class);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4, 8, 12, 16, 20, 24, 32, 38})
    void shouldRecoverOnPartiallyWrittenFinalRecord(int offsetOfWipe) throws IOException {
        // Create initial file with 3 entries
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        var startOfEnvelope2 = writeChannel.position();
        writeData(writeChannel, data); // index 2
        writeChannel.prepareForFlush().flush();
        envelopedLogFiles.close();

        // Wipe the data at various offsets through the data
        try (var channel = mirroringRepository.createWriteChannel(0).channel()) {
            int wipeAt = (int) (startOfEnvelope2 + offsetOfWipe);
            channel.position(wipeAt);
            var zeros = ByteBuffer.wrap(new byte[2 * segmentBlockSize - wipeAt]);
            channel.writeAll(zeros);
            channel.flush();
        }

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        // should initialise to prev appendIndex 1
        assertThat(envelopedLogFiles.initialise()).isOne();
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        // then we expect it to have truncated and rolled to a new file
        assertThat(mirroringRepository.logVersionsRange().to()).isOne();
        // and should be able to append without issues
        writeData(writeChannel, data); // write index 2 again
        assertThat(writeChannel.currentIndex()).isEqualTo(2);
        writeChannel.prepareForFlush().flush();

        // verify readback
        try (var readChannel = envelopedLogFiles.openReadChannel(0)) {
            var buffer = ByteBuffer.allocate(8);
            for (int i = 0; i < 3; i++) {
                buffer.clear();
                readChannel.beginChecksum();
                assertThat(readChannel.read(buffer)).isEqualTo(8);
                assertThat(buffer.array()).isEqualTo(data);
                readChannel.endChecksumAndValidate();
            }
        }
    }

    @Test
    void shouldRecoverOnPartiallyWrittenMultiEnvelopeRecord() throws IOException {
        // Create initial file with 3 entries
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var bigData = new byte[segmentBlockSize];
        Arrays.fill(bigData, (byte) 1);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        writeData(writeChannel, bigData); // index 2 - spans envelopes
        writeChannel.prepareForFlush().flush();
        var endOffset = writeChannel.position();
        envelopedLogFiles.close();

        // Ruin the last envelope in the entry
        try (var channel = mirroringRepository.createWriteChannel(0).channel()) {
            int wipeAt = (int) (endOffset - 1);
            channel.position(wipeAt);
            var zero = ByteBuffer.wrap(new byte[1]);
            channel.writeAll(zero);
            channel.flush();
        }

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        // should initialise to prev appendIndex 1
        assertThat(envelopedLogFiles.initialise()).isOne();
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        // then we expect it to have truncated and rolled to a new file
        assertThat(mirroringRepository.logVersionsRange().to()).isOne();
        // and should be able to append without issues
        writeData(writeChannel, data); // write index 2 again (with small message)
        assertThat(writeChannel.currentIndex()).isEqualTo(2);
        writeChannel.prepareForFlush().flush();

        // verify readback
        try (var readChannel = envelopedLogFiles.openReadChannel(0)) {
            var buffer = ByteBuffer.allocate(8);
            for (int i = 0; i < 3; i++) {
                buffer.clear();
                readChannel.beginChecksum();
                assertThat(readChannel.read(buffer)).isEqualTo(8);
                assertThat(buffer.array()).isEqualTo(data);
                readChannel.endChecksumAndValidate();
            }
        }
    }

    @Test
    void shouldTruncateAcrossFilesWhenLastIncompleteEntryStartsInEarlierFiles() throws IOException {
        // Create initial file with 3 entries
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var bigData = new byte[2 * totalSegments * segmentBlockSize];
        Arrays.fill(bigData, (byte) 1);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        writeData(writeChannel, bigData); // index 2 - spans multiple files
        writeChannel.prepareForFlush().flush();
        var endOffset = writeChannel.position();
        var lastLogFile = mirroringRepository.logVersionsRange().to();
        envelopedLogFiles.close();

        // Ruin the last envelope in the entry
        try (var channel = mirroringRepository.createWriteChannel(lastLogFile).channel()) {
            int wipeAt = (int) (endOffset - 1);
            channel.position(wipeAt);
            var zero = ByteBuffer.wrap(new byte[1]);
            channel.writeAll(zero);
            channel.flush();
        }

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        // should initialise to prev appendIndex 1
        assertThat(envelopedLogFiles.initialise()).isOne();
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        // then we expect it to have truncated and rolled to a new file
        assertThat(mirroringRepository.logVersionsRange().to()).isOne();
        // and should be able to append without issues
        writeData(writeChannel, data); // write index 2 again (with small message)
        assertThat(writeChannel.currentIndex()).isEqualTo(2);
        writeChannel.prepareForFlush().flush();

        // verify readback
        try (var readChannel = envelopedLogFiles.openReadChannel(0)) {
            var buffer = ByteBuffer.allocate(8);
            for (int i = 0; i < 3; i++) {
                buffer.clear();
                readChannel.beginChecksum();
                assertThat(readChannel.read(buffer)).isEqualTo(8);
                assertThat(buffer.array()).isEqualTo(data);
                readChannel.endChecksumAndValidate();
            }
        }
    }

    @Test
    void shouldRecoverIfFirstEntryIsPartialAndPreserveHeader() throws IOException {
        // generate three files
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        while (mirroringRepository.logVersionsRange().to() < 3L) {
            writeData(writeChannel, data);
        }
        writeChannel.prepareForFlush().flush();
        long lastAppendIndex = writeChannel.currentIndex();
        long endOffset = writeChannel.position();
        long lastLogFile = mirroringRepository.logVersionsRange().to();
        // keep only the third file, which should contain just a single entry
        envelopedLogFiles.prune(writeChannel.currentIndex());
        LogHeader originalHeader;
        try (var metadata = envelopedLogFiles.logFilesMetadata()) {
            metadata.next();
            originalHeader = metadata.get().logHeader();
        }
        envelopedLogFiles.close();

        // Ruin the one remaining envelope
        try (var channel = mirroringRepository.createWriteChannel(lastLogFile).channel()) {
            int wipeAt = (int) (endOffset - 1);
            channel.position(wipeAt);
            var zero = ByteBuffer.wrap(new byte[1]);
            channel.writeAll(zero);
            channel.flush();
        }

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(envelopedLogFiles.initialise()).isEqualTo(lastAppendIndex - 1);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        assertThat(mirroringRepository.logVersionsRange().to()).isEqualTo(3L);
        try (var metadata = envelopedLogFiles.logFilesMetadata()) {
            metadata.next();
            assertThat(metadata.get().logHeader()).isEqualTo(originalHeader);
        }

        // and should be able to append without issues
        writeData(writeChannel, data); // write again
        assertThat(writeChannel.currentIndex()).isEqualTo(lastAppendIndex);
        writeChannel.prepareForFlush().flush();

        // verify readback
        try (var readChannel = envelopedLogFiles.openReadChannel(lastAppendIndex)) {
            var buffer = ByteBuffer.allocate(8);
            readChannel.beginChecksum();
            assertThat(readChannel.read(buffer)).isEqualTo(8);
            assertThat(buffer.array()).isEqualTo(data);
            readChannel.endChecksumAndValidate();
        }
    }

    @Test
    void shouldRecoverWhenManyFilesPrecedeBrokenLastEntry() throws IOException {
        // Generate 4 files
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        int appendIndex = 0;
        for (int file = 0; file < 4; file++) {
            writeData(writeChannel, data);
            appendIndex++;
            envelopedLogFiles.getLogFile().forceRotate();
        }
        writeData(writeChannel, data);
        appendIndex++;
        writeChannel.prepareForFlush().flush();
        var endOffset = writeChannel.position();
        envelopedLogFiles.close();

        // Ruin the only envelope in file 4 so brokenLastEntry recovery kicks in.
        try (var channel = mirroringRepository.createWriteChannel(4).channel()) {
            int wipeAt = (int) (endOffset - 1);
            channel.position(wipeAt);
            channel.writeAll(ByteBuffer.wrap(new byte[1]));
            channel.flush();
        }

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(envelopedLogFiles.initialise()).isEqualTo(appendIndex - 2L);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        // After recovery file 4 is re-created and the cache covers [0..4].
        assertThat(mirroringRepository.logVersionsRange()).isEqualTo(LongRange.range(0L, 4L));

        // and we can keep appending without issues
        writeData(writeChannel, data);
        assertThat(writeChannel.currentIndex()).isEqualTo(appendIndex - 1L);
        writeChannel.prepareForFlush().flush();
    }

    @Test
    void shouldRecoverWithCorruptFirstEntryInFile() throws IOException {
        // Create initial files one with 2 entries and second with a single entry
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        envelopedLogFiles.getLogFile().forceRotate();
        writeData(writeChannel, data); // index 2
        writeChannel.prepareForFlush().flush();
        var endOffset = writeChannel.position();
        envelopedLogFiles.close();

        // Ruin the last envelope so that second file has no valid entries at all
        try (var channel = mirroringRepository.createWriteChannel(1).channel()) {
            int wipeAt = (int) (endOffset - 1);
            channel.position(wipeAt);
            var zero = ByteBuffer.wrap(new byte[1]);
            channel.writeAll(zero);
            channel.flush();
        }

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        // should initialise to last appendIndex 1
        assertThat(envelopedLogFiles.initialise()).isOne();
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        // then we expect it to have just carried on with recreating file 1
        assertThat(mirroringRepository.logVersionsRange().to()).isOne();
        // and should be able to re-append without issues
        writeData(writeChannel, data); // write index 2
        assertThat(writeChannel.currentIndex()).isEqualTo(2);
        writeChannel.prepareForFlush().flush();

        // verify readback
        try (var readChannel = envelopedLogFiles.openReadChannel(0)) {
            var buffer = ByteBuffer.allocate(8);
            for (int i = 0; i < 3; i++) {
                buffer.clear();
                readChannel.beginChecksum();
                assertThat(readChannel.read(buffer)).isEqualTo(8);
                assertThat(buffer.array()).isEqualTo(data);
                readChannel.endChecksumAndValidate();
            }
        }
    }

    @Test
    void shouldNotTruncateOnHeaderOnlyFile() throws IOException {
        // Create initial files one with 2 entries one that is empty and third with a single entry
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        envelopedLogFiles.getLogFile().forceRotate();
        // rotate again to leave a header only file
        envelopedLogFiles.getLogFile().forceRotate();
        writeData(writeChannel, data); // index 2
        writeChannel.prepareForFlush().flush();
        envelopedLogFiles.close();

        // when
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        // should initialise to last appendIndex 2 without any truncation
        assertThat(envelopedLogFiles.initialise()).isEqualTo(2L);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();

        // then we expect it to have just carried on with recreating file 1
        assertThat(mirroringRepository.logVersionsRange().to()).isEqualTo(2);
        // and should be able to re-append without issues
        writeData(writeChannel, data); // write index 3
        assertThat(writeChannel.currentIndex()).isEqualTo(3);
        writeChannel.prepareForFlush().flush();

        // verify readback
        try (var readChannel = envelopedLogFiles.openReadChannel(0)) {
            var buffer = ByteBuffer.allocate(8);
            for (int i = 0; i < 4; i++) {
                buffer.clear();
                readChannel.beginChecksum();
                assertThat(readChannel.read(buffer)).isEqualTo(8);
                assertThat(buffer.array()).isEqualTo(data);
                readChannel.endChecksumAndValidate();
            }
        }
    }

    @Test
    void shouldDeleteEntrylessTrailingFileWhenReopeningEarlierFile() throws IOException {
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        writeData(writeChannel, data); // index 2
        writeChannel.prepareForFlush().flush();
        // lands mid-segment, so the truncation's fresh file 1 opens with a START_OFFSET filler
        envelopedLogFiles.truncate(2);
        envelopedLogFiles.close();

        // restart before anything is appended to file 1: the tail is found at the end of file 0
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(envelopedLogFiles.initialise()).isEqualTo(1L);
        assertThat(mirroringRepository.logVersionsRange().to()).isEqualTo(BASE_VERSION);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 2
        writeChannel.prepareForFlush().flush();
        envelopedLogFiles.close();

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(envelopedLogFiles.initialise()).isEqualTo(2L);
    }

    @Test
    void shouldRecoverWhenRotationOutOfReopenedEarlierFileCrashes() throws Exception {
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        writeData(writeChannel, data); // index 2
        writeChannel.prepareForFlush().flush();
        // lands mid-segment, so the truncation's fresh file 1 opens with a START_OFFSET filler
        envelopedLogFiles.truncate(2);
        envelopedLogFiles.close();

        // the process dies mid-rotation: the replacement file 1 is staged but never renamed into place
        var crashOnPublish = new MethodGuardedAdversary(
                new CountingAdversary(1, false), LogsRepository.class.getDeclaredMethod("publishTempFile", long.class));
        recreateEnvelopedLogFiles(
                LatestVersions.LATEST_KERNEL_VERSION,
                LogTracers.NULL,
                new AdversarialFileSystemAbstraction(crashOnPublish, fs),
                totalSegments);
        assertThat(envelopedLogFiles.initialise()).isEqualTo(1L);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 2, appended to file 0
        writeChannel.prepareForFlush().flush();
        assertThatThrownBy(envelopedLogFiles.getLogFile()::forceRotate);
        assertThat(crashOnPublish.getLastAdversaryException()).isPresent();
        envelopedLogFiles.close();

        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(envelopedLogFiles.initialise()).isEqualTo(2L);
    }

    @Test
    void shouldReleaseReplacedWriterWhenSkippingAhead() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        writeChannel.prepareForFlush().flush();

        envelopedLogFiles.getLogFile().skip(10, 1234, 0, -1, UNKNOWN_TX_ID, LATEST_KERNEL_VERSION, STORE_IDENTIFIER);
        envelopedLogFiles.close();

        assertThat(memoryTracker.estimatedHeapMemory()).isZero();
        assertThat(memoryTracker.usedNativeMemory()).isZero();
    }

    @Test
    void shouldWriteTheSkippedToKernelVersionIntoTheNewHeader() throws IOException {
        envelopedLogFiles.initialise();
        assertThat(oldestHeaderKernelVersion()).isEqualTo(LATEST_KERNEL_VERSION);

        envelopedLogFiles
                .getLogFile()
                .skip(10, 1234, 0, -1, UNKNOWN_TX_ID, KernelVersion.GLORIOUS_FUTURE, STORE_IDENTIFIER);

        assertThat(oldestHeaderKernelVersion()).isEqualTo(KernelVersion.GLORIOUS_FUTURE);
        assertThat(logHeaderFactory.getCurrentDatabaseVersion()).isEqualTo(KernelVersion.GLORIOUS_FUTURE);
    }

    // A merged log that a store copy already brought past the snapshot index must keep the version on disk.
    @Test
    void shouldKeepTheKernelVersionWhenSkippingToAnIndexTheLogAlreadyHas() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        writeChannel.prepareForFlush().flush();
        long appendedIndex = writeChannel.currentIndex();

        envelopedLogFiles
                .getLogFile()
                .skip(appendedIndex, 1234, 0, -1, UNKNOWN_TX_ID, KernelVersion.GLORIOUS_FUTURE, STORE_IDENTIFIER);

        assertThat(envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex())
                .isEqualTo(appendedIndex);
        assertThat(logHeaderFactory.getCurrentDatabaseVersion()).isEqualTo(LATEST_KERNEL_VERSION);
    }

    // The skip deletes every file before it writes the new header, so a missing version must be refused first.
    @Test
    void shouldRefuseToSkipWithoutAKernelVersionBeforeDeletingAnyFile() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        writeChannel.prepareForFlush().flush();
        long appendedIndex = writeChannel.currentIndex();
        long newestFileBefore = mirroringRepository.logVersionsRange().to();

        assertThatThrownBy(() ->
                        envelopedLogFiles.getLogFile().skip(10, 1234, 0, -1, UNKNOWN_TX_ID, null, STORE_IDENTIFIER))
                .isInstanceOf(NullPointerException.class);

        assertThat(mirroringRepository.logVersionsRange().to()).isEqualTo(newestFileBefore);
        assertThat(envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex())
                .isEqualTo(appendedIndex);
        try (var readChannel = envelopedLogFiles.openReadChannel(appendedIndex)) {
            assertThat(readChannel).isNotNull();
        }
    }

    // The new file's header is written after the skip, so it shows whether the skip left the identifier behind.
    @Test
    void shouldWriteTheSkippedToStoreIdentifierIntoTheNewHeaderAndTheFilesAfterIt() throws IOException {
        envelopedLogFiles.initialise();
        assertThat(newestHeaderStoreIdentifier()).isEqualTo(STORE_IDENTIFIER);

        envelopedLogFiles
                .getLogFile()
                .skip(10, 1234, 0, -1, UNKNOWN_TX_ID, LATEST_KERNEL_VERSION, OTHER_STORE_IDENTIFIER);
        assertThat(newestHeaderStoreIdentifier()).isEqualTo(OTHER_STORE_IDENTIFIER);

        envelopedLogFiles.getLogFile().forceRotate();
        assertThat(newestHeaderStoreIdentifier()).isEqualTo(OTHER_STORE_IDENTIFIER);
    }

    @Test
    void shouldKeepTheStoreIdentifierWhenSkippingToAnIndexTheLogAlreadyHas() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        writeChannel.prepareForFlush().flush();
        long appendedIndex = writeChannel.currentIndex();

        envelopedLogFiles
                .getLogFile()
                .skip(appendedIndex, 1234, 0, -1, UNKNOWN_TX_ID, LATEST_KERNEL_VERSION, OTHER_STORE_IDENTIFIER);
        envelopedLogFiles.getLogFile().forceRotate();

        assertThat(newestHeaderStoreIdentifier()).isEqualTo(STORE_IDENTIFIER);
    }

    @Test
    void shouldRefuseToSkipWithoutAStoreIdentifierBeforeDeletingAnyFile() throws IOException {
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        writeChannel.prepareForFlush().flush();
        long appendedIndex = writeChannel.currentIndex();
        long newestFileBefore = mirroringRepository.logVersionsRange().to();

        assertThatThrownBy(() -> envelopedLogFiles
                        .getLogFile()
                        .skip(10, 1234, 0, -1, UNKNOWN_TX_ID, LATEST_KERNEL_VERSION, null))
                .isInstanceOf(NullPointerException.class);

        assertThat(mirroringRepository.logVersionsRange().to()).isEqualTo(newestFileBefore);
        try (var readChannel = envelopedLogFiles.openReadChannel(appendedIndex)) {
            assertThat(readChannel).isNotNull();
        }
    }

    private StoreIdentifier newestHeaderStoreIdentifier() throws IOException {
        var newest = mirroringRepository.pathFor(
                mirroringRepository.logVersionsRange().to());
        return LogHeaderReader.readLogHeader(fs, newest, memoryTracker).getStoreIdentifier();
    }

    private KernelVersion oldestHeaderKernelVersion() throws IOException {
        try (var readChannel = envelopedLogFiles.openReadChannel()) {
            return readChannel.logHeader().getKernelVersion();
        }
    }

    @Test
    void shouldBeAbleToInitialiseTwiceWithoutException() throws IOException {
        // Create initial file with 2 entries
        assertThat(envelopedLogFiles.initialise()).isEqualTo(-1L);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();
        // should be fine to call initialise again
        assertThat(envelopedLogFiles.initialise()).isEqualTo(-1L);
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        writeChannel.prepareForFlush().flush();
        long expectedAppendIndex = writeChannel.currentIndex();
        // calling initialise on now non-empty files should also not cause issues
        assertThat(envelopedLogFiles.initialise()).isEqualTo(expectedAppendIndex);
        writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data);
        assertThat(writeChannel.currentIndex()).isEqualTo(expectedAppendIndex + 1);
    }

    @Test
    void shouldResetWriteChannelToLatestIndex() throws IOException {
        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data); // index 0
        writeData(writeChannel, data); // index 1
        writeData(writeChannel, data); // index 2
        writeChannel.prepareForFlush().flush();

        // when - as after a store copy has replaced the log files
        var latestLogIndex = envelopedLogFiles.getLogFile().resetWriteChannelToLatestIndex();

        // then - the write channel continues from the end of the log
        assertThat(latestLogIndex).isEqualTo(2);
        writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        assertThat(envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex())
                .isEqualTo(3);
    }

    @Test
    void shouldAdoptTheReplacedLogsStoreIdentifierOnReset() throws IOException {
        // given - log files of another store, as a store copy brings them
        logHeaderFactory.setStoreIdentifier(OTHER_STORE_IDENTIFIER);
        envelopedLogFiles.initialise();
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        writeChannel.prepareForFlush().flush();
        envelopedLogFiles.close();
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(newestHeaderStoreIdentifier()).isEqualTo(OTHER_STORE_IDENTIFIER);

        // when
        envelopedLogFiles.getLogFile().resetWriteChannelToLatestIndex();
        envelopedLogFiles.getLogFile().forceRotate();

        // then - the factory was bootstrapped with STORE_IDENTIFIER, so only the reset can carry OTHER into the new
        // file
        assertThat(newestHeaderStoreIdentifier()).isEqualTo(OTHER_STORE_IDENTIFIER);
    }

    @Test
    void shouldNotCreateLogFileWhenResettingWithoutAnyLogFiles() throws IOException {
        envelopedLogFiles.initialise();

        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, data);
        writeChannel.prepareForFlush().flush();
        envelopedLogFiles.close();

        // given - a store copy that brought no log files with it
        for (var version : mirroringRepository.logVersions(false)) {
            fs.deleteFile(mirroringRepository.pathFor(version));
        }
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(mirroringRepository.isEmpty()).isTrue();

        // when
        var latestLogIndex = envelopedLogFiles.getLogFile().resetWriteChannelToLatestIndex();

        // then - creating the first log file is left to whoever seeds the store
        assertThat(latestLogIndex).isEqualTo(-1);
        assertThat(mirroringRepository.isEmpty()).isTrue();
    }

    @Test
    void truncatingFirstItemInFileShouldPreservePrevTerm() throws IOException {
        // Create initial files one with 2 entries one that is empty and third with a single entry
        envelopedLogFiles.initialise();
        var data = EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8);
        var writer = envelopedLogFiles.getLogFile().currentWriteChannel();
        writer.beginChecksumForWriting();
        writer.putContentType(LogEnvelopeHeader.KERNEL_CONTENT_TYPE);
        writer.putVersion(LatestVersions.LATEST_KERNEL_VERSION.version());
        writer.putTerm(80L);
        writer.write(ByteBuffer.wrap(data));
        writer.putChecksum();
        writer.beginChecksumForWriting();
        writer.putContentType(LogEnvelopeHeader.KERNEL_CONTENT_TYPE);
        writer.putVersion(LatestVersions.LATEST_KERNEL_VERSION.version());
        writer.putTerm(81L);
        writer.write(ByteBuffer.wrap(data));
        writer.putChecksum();
        writer.beginChecksumForWriting();
        writer.putContentType(LogEnvelopeHeader.KERNEL_CONTENT_TYPE);
        writer.putVersion(LatestVersions.LATEST_KERNEL_VERSION.version());
        writer.putTerm(82L);
        writer.write(ByteBuffer.wrap(data));
        writer.putChecksum();
        // rotate into new file
        envelopedLogFiles.getLogFile().forceRotate();
        writer = envelopedLogFiles.getLogFile().currentWriteChannel();
        writer.beginChecksumForWriting();
        writer.putContentType(LogEnvelopeHeader.KERNEL_CONTENT_TYPE);
        writer.putVersion(LatestVersions.LATEST_KERNEL_VERSION.version());
        writer.putTerm(83L);
        writer.write(ByteBuffer.wrap(data));
        writer.putChecksum();
        writer.prepareForFlush().flush();
        // verify term information
        try (var reader = envelopedLogFiles.openReadChannel()) {
            // initial file starts on term -1
            assertThat(reader.logHeader().getLastTerm()).isEqualTo(-1L);
            reader.alignWithStartEntry();
            assertThat(reader.getTerm()).isEqualTo(80L);
            reader.goToNextEntry();
            assertThat(reader.getTerm()).isEqualTo(81L);
            reader.goToNextEntry();
            assertThat(reader.getTerm()).isEqualTo(82L);
            // move onto next file
            reader.goToNextEntry();
            assertThat(reader.logHeader().getLogVersion()).isOne();
            assertThat(reader.logHeader().getLastTerm()).isEqualTo(82L);
            assertThat(reader.getTerm()).isEqualTo(83L);
        }
        // truncate away the first entry in second file
        long truncateIndex = writer.currentIndex();
        envelopedLogFiles.truncate(truncateIndex);
        try (var reader = envelopedLogFiles.openReadChannel(3)) {
            // should be log version 2, since we truncated and rolled the version 1 file
            assertThat(reader.logHeader().getLogVersion()).isEqualTo(2L);
            // the term should be rolled over from remaining file
            assertThat(reader.logHeader().getLastTerm()).isEqualTo(82L);
        }
    }

    @Test
    void shouldVerifyWriteChannelCalibration() throws IOException {
        envelopedLogFiles.initialise();

        for (var i = 0; i < randomSupport.nextInt(1, 5); i++) {
            writeData(
                    envelopedLogFiles.getLogFile().currentWriteChannel(),
                    EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        }
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();
        // in-band appends keep the tracked state calibrated
        envelopedLogFiles.getLogFile().verifyWriteChannelCalibration();

        var firstIndex = envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex();
        try (var reader = envelopedLogFiles.openReadChannel(firstIndex)) {
            reader.goToEntry(firstIndex);
            reader.goToEndOfEntry();

            // entries written through a second channel land on disk without the tracked state seeing them
            try (var scopedBuffer = new HeapScopedBuffer(
                            segmentBlockSize, ByteOrder.LITTLE_ENDIAN, EmptyMemoryTracker.INSTANCE);
                    var otherWriteChannel = new EnvelopeWriteChannel(
                            mirroringRepository
                                    .openWriteChannel(mirroringRepository
                                            .logVersionsRange()
                                            .to())
                                    .channel()
                                    .position(envelopedLogFiles
                                            .getLogFile()
                                            .currentWriteChannel()
                                            .position()),
                            scopedBuffer,
                            LogFormat.V11,
                            segmentBlockSize,
                            reader.getChecksum(),
                            firstIndex,
                            reader.getTerm(),
                            reader.getMaxTxId(),
                            LogTracers.NULL,
                            LogRotation.NO_ROTATION)) {
                writeData(otherWriteChannel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
                otherWriteChannel.prepareForFlush().flush();
            }
        }

        assertThatThrownBy(() -> envelopedLogFiles.getLogFile().verifyWriteChannelCalibration())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("diverged from the on-disk tail");
    }

    @Test
    void verifyWriteChannelCalibrationShouldFailIfDirtyTail() throws IOException {
        envelopedLogFiles.initialise();

        for (var i = 0; i < randomSupport.nextInt(1, 5); i++) {
            writeData(
                    envelopedLogFiles.getLogFile().currentWriteChannel(),
                    EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        }
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        var data = randomSupport.nextBytes(16);
        envelopedLogFiles.getLogFile().currentWriteChannel().directPutAll(ByteBuffer.wrap(data), -1);
        assertThatThrownBy(() -> envelopedLogFiles.getLogFile().verifyWriteChannelCalibration())
                .hasMessageContaining("Incomplete entry found at the end of the log");
    }

    /**
     * The checksum chains over the envelope's index, term and payload, so any on-disk change to the tail entry
     * surfaces as a checksum divergence.
     */
    @Test
    void verifyWriteChannelCalibrationShouldFailWhenTheTailEntryChangesOnDisk() throws IOException {
        envelopedLogFiles.initialise();
        var channel = envelopedLogFiles.getLogFile().currentWriteChannel();
        long entryStart = channel.position();
        writeData(channel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        channel.prepareForFlush().flush();
        envelopedLogFiles.getLogFile().verifyWriteChannelCalibration();

        rewriteEntryPayloadOnDisk(channel, entryStart, channel.position());

        assertThatThrownBy(() -> envelopedLogFiles.getLogFile().verifyWriteChannelCalibration())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("diverged from the on-disk tail");
    }

    @Test
    void forceRotateShouldRefuseWhileAnEnvelopeIsHalfWritten() throws IOException {
        envelopedLogFiles.initialise();
        var channel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(channel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        long version = mirroringRepository.logVersionsRange().to();

        channel.beginChecksumForWriting();

        assertThatThrownBy(() -> envelopedLogFiles.getLogFile().forceRotate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Cannot force a rotation");
        assertThat(mirroringRepository.logVersionsRange().to()).isEqualTo(version);
    }

    @Test
    void truncateShouldDiscardTxIdPendingFromAnUnwrittenEntry() throws IOException {
        envelopedLogFiles.initialise();
        var channel = envelopedLogFiles.getLogFile().currentWriteChannel();

        channel.putTxId(1);
        writeData(channel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        writeData(channel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        channel.prepareForFlush().flush();
        assertThat(channel.currentMaxTxId()).isEqualTo(1);

        // the entry this id belonged to never gets written
        channel.putTxId(2);
        envelopedLogFiles.truncate(channel.currentIndex());

        channel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(channel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        assertThat(channel.currentMaxTxId()).isEqualTo(1);
    }

    @Test
    void verifyWriteChannelCalibrationIsNoOpBeforeFirstEntry() throws IOException {
        envelopedLogFiles.initialise();

        // nothing beyond the header segment: there is no tail to compare against
        envelopedLogFiles.getLogFile().verifyWriteChannelCalibration();
    }

    /**
     * A follower that truncates and then wins an election verifies before appending anything, so the only thing
     * past the header segment is the START_OFFSET filler. The filler carries no index or term, so comparing the
     * tracked state against it would report divergence on a perfectly calibrated channel.
     */
    @Test
    void verifyWriteChannelCalibrationIsNoOpOnFillerOnlyTailAfterTruncation() throws IOException {
        envelopedLogFiles.initialise();

        for (var i = 0; i < 3; i++) {
            writeData(
                    envelopedLogFiles.getLogFile().currentWriteChannel(),
                    EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        }
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        // lands mid-segment, so the truncation's fresh file opens with a filler rather than at a bare boundary
        envelopedLogFiles.truncate(1);

        // past the header segment, so the "nothing written yet" shortcut is not what makes this pass
        assertThat(envelopedLogFiles.getLogFile().currentWriteChannel().position())
                .isGreaterThan(segmentBlockSize);
        // and the channel does track a real entry, which a sentinel-valued tail would disagree with
        assertThat(envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex())
                .isEqualTo(0);

        envelopedLogFiles.getLogFile().verifyWriteChannelCalibration();
    }

    /**
     * A write position exactly on a segment boundary points at a segment holding no entry yet, so the tail scan
     * has to step back a whole segment to find one. The skew arm is what pins that step-back: without it the
     * scan starts at the end, finds no entry at all, and would report any tracked state as calibrated.
     */
    @Test
    void verifyWriteChannelCalibrationStepsBackFromASegmentAlignedPosition() throws IOException {
        envelopedLogFiles.initialise();

        var channel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(channel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        long lastEntryStart = channel.position();
        // a second entry sized to consume the rest of the segment exactly, landing the position on the boundary
        int untilBoundary = (int) (segmentBlockSize - (channel.position() % segmentBlockSize));
        writeData(channel, randomSupport.nextBytes(untilBoundary - channel.envelopeHeaderSize()));
        channel.prepareForFlush().flush();
        assertThat(channel.position() % segmentBlockSize).isEqualTo(0);

        envelopedLogFiles.getLogFile().verifyWriteChannelCalibration();

        // same length, so the write position stays on the boundary
        rewriteEntryPayloadOnDisk(channel, lastEntryStart, channel.position());
        assertThatThrownBy(() -> envelopedLogFiles.getLogFile().verifyWriteChannelCalibration())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("diverged from the on-disk tail");
    }

    @Test
    @Disabled("Currently flaky due to a change when opening a read channel and seting position. This causes the tail"
            + " checker to not catch the dirty bytes properly. Should be enabled when fixed")
    void shouldTruncateAndRecoveryWriteChannelAfterGarbage() throws IOException {
        envelopedLogFiles.initialise();

        for (var i = 0; i < randomSupport.nextInt(0, 5); i++) {
            writeData(
                    envelopedLogFiles.getLogFile().currentWriteChannel(),
                    EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        }
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();
        var lastGoodIndex = envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex();

        var data = randomSupport.nextBytes(16);
        envelopedLogFiles.getLogFile().currentWriteChannel().directPutAll(ByteBuffer.wrap(data), -1);
        envelopedLogFiles.getLogFile().truncateToLastSafeEntry(0);
        assertThat(envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex())
                .isEqualTo(lastGoodIndex);
        writeData(
                envelopedLogFiles.getLogFile().currentWriteChannel(),
                EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        assertThat(envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex())
                .isEqualTo(lastGoodIndex + 1);
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();

        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            envelopeReadChannel.alignWithStartEntry();
            while (envelopeReadChannel.entryIndex() != lastGoodIndex + 1) {
                envelopeReadChannel.goToEndOfEntry();
            }
        }
    }

    @Test
    void shouldTruncateAndRecoveryWithNoChangeIfNoGarbage() throws IOException {
        envelopedLogFiles.initialise();

        for (var i = 0; i < randomSupport.nextInt(0, 5); i++) {
            writeData(
                    envelopedLogFiles.getLogFile().currentWriteChannel(),
                    EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        }
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();
        var lastGoodIndex = envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex();
        envelopedLogFiles.getLogFile().truncateToLastSafeEntry(0);
        assertThat(envelopedLogFiles.getLogFile().currentWriteChannel().currentIndex())
                .isEqualTo(lastGoodIndex);
        try (var envelopeReadChannel = envelopedLogFiles.openReadChannel()) {
            envelopeReadChannel.alignWithStartEntry();
            while (envelopeReadChannel.entryIndex() != lastGoodIndex) {
                envelopeReadChannel.goToEndOfEntry();
            }
        }
    }

    private static class RotationInterruptor implements LogTracers {
        public static final String BLOCK_ROTATION = "Block rotation";
        private final LogAppendEvent logAppendEvent = new LogAppendEvent() {
            @Override
            public void appendedBytes(long bytes) {}

            @Override
            public void close() {}

            @Override
            public void setLogRotated(boolean logRotated) {}

            @Override
            public AppendTransactionEvent beginAppendTransaction(int appendItems) {
                return null;
            }

            @Override
            public LogForceWaitEvent beginLogForceWait() {
                return null;
            }

            @Override
            public LogForceEvent beginLogForce() {
                return null;
            }

            @Override
            public LogRotateEvent beginLogRotate() {

                throw new RuntimeException(BLOCK_ROTATION);
            }
        };

        @Override
        public LogFileCreateEvent createLogFile() {
            return LogFileCreateEvent.NULL;
        }

        @Override
        public void openLogFile(Path filePath) {}

        @Override
        public void closeLogFile(Path filePath) {}

        @Override
        public LogAppendEvent logAppend() {
            return logAppendEvent;
        }

        @Override
        public LogFileFlushEvent flushFile() {
            return LogFileFlushEvent.NULL;
        }

        @Override
        public long appendedBytes() {
            return 0;
        }

        @Override
        public long numberOfLogRotations() {
            return 0;
        }

        @Override
        public long logRotationAccumulatedTotalTimeMillis() {
            return 0;
        }

        @Override
        public long lastLogRotationTimeMillis() {
            return 0;
        }

        @Override
        public long numberOfFlushes() {
            return 0;
        }

        @Override
        public long lastTransactionLogAppendBatch() {
            return 0;
        }

        @Override
        public long batchesAppended() {
            return 0;
        }

        @Override
        public long rolledbackBatches() {
            return 0;
        }

        @Override
        public long rolledbackBatchedTransactions() {
            return 0;
        }
    }

    @Test
    void adversarialFileTest() throws Exception {
        envelopedLogFiles.initialise();

        // Create data that overflows into new file
        var largeData = new byte[segmentBlockSize];
        var writeChannel = envelopedLogFiles.getLogFile().currentWriteChannel();
        writeData(writeChannel, EIGHT_BYTES_MESSAGE.getBytes(StandardCharsets.UTF_8));
        while (mirroringRepository.latestVersion() < 1) {
            writeData(writeChannel, largeData);
        }
        envelopedLogFiles.close();
        // clip end to make incomplete entry in file
        try (var truncator = mirroringRepository.createWriteChannel(1L)) {
            truncator.channel().truncate(segmentBlockSize + writeChannel.envelopeHeaderSize());
        }
        // restart to truncate and roll due to broken last entry
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        long index = envelopedLogFiles.initialise();
        envelopedLogFiles.close();
        // recreate again to do an interrupted truncate before rotation leaving the final empty file stranded
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION, new RotationInterruptor());
        envelopedLogFiles.initialise();
        assertThatThrownBy(() -> envelopedLogFiles.truncate(index)).hasMessage(RotationInterruptor.BLOCK_ROTATION);
        envelopedLogFiles.close();
        // recreate again
        recreateEnvelopedLogFiles(LatestVersions.LATEST_KERNEL_VERSION);
        envelopedLogFiles.initialise();
    }

    private byte[][] shuffledMessages(byte[] messageOne, byte[] messageTwo, byte[] messageThree, byte[] messageFour) {
        var list = new ArrayList<>(List.of(messageOne, messageTwo, messageThree, messageFour));
        Collections.shuffle(list, randomSupport.random());

        return list.toArray(new byte[0][]);
    }

    private static long gotToEndOfNextEntry(EnvelopeReadChannel envelopeReadChannel) throws IOException {
        long position;
        do {
            position = envelopeReadChannel.goToNextEnvelope();
        } while (envelopeReadChannel.payloadType != EnvelopeType.FULL
                && envelopeReadChannel.payloadType != EnvelopeType.END);
        return position;
    }

    private void verifyReadingAtPositions(ArrayList<Pair<Long, Long>> positions) throws IOException {
        int readCount = 0;
        for (var pos : positions) {
            var channel = mirroringRepository.openReadChannel(pos.first());
            try (var reader = envelopedLogFiles.envelopedReadChannel(channel)) {
                var posMarker = new LogPositionMarker();
                posMarker.mark(pos.first(), pos.other());
                reader.setLogPosition(posMarker);
                var messageSize = shuffledMessageSize(readCount);
                var readData = new byte[messageSize];
                reader.get(readData, messageSize);
                assertThat(readData[0]).isEqualTo((byte) (readCount & 0xFF));
                assertThat(readData[messageSize - 1]).isEqualTo(readData[0]);
                readCount++;
            }
        }
    }

    private int writeManyMessages(byte[] data) throws IOException {
        var messagesPerFile = totalFileDataSize / data.length; // does not include envelope overhead
        var minimumFiles = 3;
        var totalMessages = messagesPerFile * minimumFiles;

        for (int i = 0; i < totalMessages; i++) {
            writeData(envelopedLogFiles.getLogFile().currentWriteChannel(), data);
        }
        envelopedLogFiles.getLogFile().currentWriteChannel().prepareForFlush().flush();
        return totalMessages;
    }
}
