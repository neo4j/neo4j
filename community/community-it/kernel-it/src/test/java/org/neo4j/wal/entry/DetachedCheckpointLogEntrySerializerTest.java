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
package org.neo4j.wal.entry;

import static org.apache.commons.lang3.RandomStringUtils.randomAlphabetic;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.fs.ChannelNativeAccessor.EMPTY_ACCESSOR;
import static org.neo4j.kernel.KernelVersion.DEFAULT_BOOTSTRAP_VERSION;
import static org.neo4j.kernel.KernelVersion.VERSION_APPEND_INDEX_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_CHECKPOINT_BATCH_CHECKSUM_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_CHECKPOINT_CONSENSUS_INDEX_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_CHECKPOINT_NOT_COMPLETED_POSITION_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_CHECKPOINT_POWER_OF_2_IN_ENVELOPES;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.StoreIdSerialization.MAX_STORE_ID_LENGTH;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;
import static org.neo4j.test.LatestVersions.LATEST_LOG_FORMAT;
import static org.neo4j.wal.LogVersionBridge.NO_MORE_CHANNELS;
import static org.neo4j.wal.entry.LogEntrySerializationSets.serializationSet;
import static org.neo4j.wal.entry.LogEntryTypeCodes.DETACHED_CHECK_POINT_V5_0;
import static org.neo4j.wal.entry.v50.DetachedCheckpointLogEntrySerializerV5_0.RECORD_LENGTH_BYTES;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.PhysicalFlushableLogChannel;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.io.memory.HeapScopedBuffer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.transaction.tracing.DatabaseTracer;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.LegacyTransactionId;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.StoreIdSerialization;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.arguments.KernelVersionSource;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.PhysicalLogVersionedStoreChannel;
import org.neo4j.wal.ReadAheadLogChannel;
import org.neo4j.wal.ReadableLogPositionAwareChannel;
import org.neo4j.wal.entry.v202608.DetachedCheckpointLogEntrySerializerV2026_08;
import org.neo4j.wal.entry.v202608.LogEntryDetachedCheckpointV2026_08;
import org.neo4j.wal.entry.v202610.DetachedCheckpointLogEntrySerializerV2026_10;
import org.neo4j.wal.entry.v202610.LogEntryDetachedCheckpointV2026_10;
import org.neo4j.wal.entry.v202611.DetachedCheckpointLogEntrySerializerV2026_11;
import org.neo4j.wal.entry.v202611.LogEntryDetachedCheckpointV2026_11;
import org.neo4j.wal.entry.v50.LogEntryDetachedCheckpointV5_0;
import org.neo4j.wal.entry.v520.LogEntryDetachedCheckpointV5_20;
import org.neo4j.wal.entry.v522.LogEntryDetachedCheckpointV5_22;

@TestDirectoryExtension
class DetachedCheckpointLogEntrySerializerTest {

    private static final StoreId TEST_STORE_ID = new StoreId(3, 4, "engine-1", "format-1", 11, 22);

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    @Test
    void writeAndParseCheckpointKernelVersion() throws IOException {
        try (var buffer = new HeapScopedBuffer((int) kibiBytes(1), ByteOrder.LITTLE_ENDIAN, INSTANCE)) {
            Path path = directory.createFile("a");
            StoreChannel storeChannel = fs.write(path);
            try (PhysicalFlushableLogChannel writeChannel = new PhysicalFlushableLogChannel(storeChannel, buffer)) {
                writeCheckpoint(writeChannel, KernelVersion.V5_0, "c".repeat(1024));
            }

            VersionAwareLogEntryReader entryReader = new VersionAwareLogEntryReader(
                    StorageEngineFactory.defaultStorageEngine().commandReaderFactory(),
                    LatestVersions.BINARY_VERSIONS,
                    INSTANCE);
            try (var readChannel = new ReadAheadLogChannel(
                    new PhysicalLogVersionedStoreChannel(
                            fs.read(path), 0, LATEST_LOG_FORMAT, path, EMPTY_ACCESSOR, DatabaseTracer.NULL),
                    NO_MORE_CHANNELS,
                    INSTANCE)) {
                var checkpointV50 = readCheckpoint(entryReader, readChannel);
                assertEquals(DETACHED_CHECK_POINT_V5_0, checkpointV50.getType());
                assertEquals(KernelVersion.V5_0, checkpointV50.kernelVersion());
                assertEquals(new LogPosition(100, 200), checkpointV50.getCheckpointedLogPosition());
                assertEquals(TEST_STORE_ID, checkpointV50.getStoreId());
                assertEquals(
                        new LegacyTransactionId(70, 70, KernelVersion.V5_0, 80, 90, UNKNOWN_CONSENSUS_INDEX),
                        checkpointV50.getTransactionId());
            }
        }
    }

    @Test
    void failToParse50CheckpointWithOlderKernelVersion() throws IOException {
        try (var buffer = new HeapScopedBuffer((int) kibiBytes(1), ByteOrder.LITTLE_ENDIAN, INSTANCE)) {
            Path path = directory.createFile("a");
            StoreChannel storeChannel = fs.write(path);
            try (PhysicalFlushableLogChannel writeChannel = new PhysicalFlushableLogChannel(storeChannel, buffer)) {
                byte[] storeIdBuffer = new byte[MAX_STORE_ID_LENGTH];
                StoreIdSerialization.serializeWithFixedSize(TEST_STORE_ID, ByteBuffer.wrap(storeIdBuffer));
                writeChannel
                        .put(KernelVersion.V4_4.version())
                        .put(DETACHED_CHECK_POINT_V5_0)
                        .putLong(1)
                        .putLong(2)
                        .putLong(3)
                        .put(storeIdBuffer, storeIdBuffer.length)
                        .putLong(4)
                        .putInt(5)
                        .putLong(6)
                        .putShort((short) 4)
                        .put(new byte[] {7, 8, 9, 10}, 4);
                writeChannel.putChecksum();
            }

            VersionAwareLogEntryReader entryReader = new VersionAwareLogEntryReader(
                    StorageEngineFactory.defaultStorageEngine().commandReaderFactory(),
                    LatestVersions.BINARY_VERSIONS,
                    EmptyMemoryTracker.INSTANCE);
            try (var readChannel = new ReadAheadLogChannel(
                    new PhysicalLogVersionedStoreChannel(
                            fs.read(path), 1, LogFormat.V7, path, EMPTY_ACCESSOR, DatabaseTracer.NULL),
                    NO_MORE_CHANNELS,
                    INSTANCE)) {
                assertThatThrownBy(() -> readCheckpoint(entryReader, readChannel))
                        .rootCause()
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @ParameterizedTest
    @KernelVersionSource(atLeast = "5.0")
    void detachedCheckpointEntryHasSpecificLength(KernelVersion kernelVersion) throws IOException {
        try (var buffer = new HeapScopedBuffer((int) kibiBytes(1), ByteOrder.LITTLE_ENDIAN, INSTANCE)) {
            StoreChannel storeChannel = fs.write(directory.createFile("a"));
            try (PhysicalFlushableLogChannel writeChannel = new PhysicalFlushableLogChannel(storeChannel, buffer)) {
                long initialPosition = writeChannel.position();
                writeCheckpoint(writeChannel, kernelVersion, "checkpoint reason");

                assertThat(writeChannel.position() - initialPosition).isEqualTo(expectedRecordLength(kernelVersion));
            }
        }
    }

    private static int expectedRecordLength(KernelVersion kernelVersion) {
        if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_CONSENSUS_INDEX_INTRODUCED)) {
            return DetachedCheckpointLogEntrySerializerV2026_10.RECORD_LENGTH_BYTES;
        }
        return kernelVersion.isAtLeast(VERSION_CHECKPOINT_POWER_OF_2_IN_ENVELOPES)
                ? DetachedCheckpointLogEntrySerializerV2026_08.RECORD_LENGTH_BYTES
                : RECORD_LENGTH_BYTES;
    }

    @ParameterizedTest
    @KernelVersionSource(atLeast = "5.0")
    void anyCheckpointEntryHaveTheSameSize(KernelVersion kernelVersion) throws IOException {
        try (var buffer = new HeapScopedBuffer((int) kibiBytes(1), ByteOrder.LITTLE_ENDIAN, INSTANCE)) {
            StoreChannel storeChannel = fs.write(directory.createFile("b"));
            try (PhysicalFlushableLogChannel writeChannel = new PhysicalFlushableLogChannel(storeChannel, buffer)) {

                for (int i = 0; i < 100; i++) {
                    long initialPosition = writeChannel.position();
                    writeCheckpoint(writeChannel, kernelVersion, randomAlphabetic(10, 512));
                    long recordLength = writeChannel.position() - initialPosition;
                    assertThat(recordLength).isEqualTo(expectedRecordLength(kernelVersion));
                }
            }
        }
    }

    @ParameterizedTest
    @KernelVersionSource(atLeast = "5.0")
    void longCheckpointReasonIsTrimmedToFit(KernelVersion kernelVersion) throws IOException {
        try (var buffer = new HeapScopedBuffer((int) kibiBytes(1), ByteOrder.LITTLE_ENDIAN, INSTANCE)) {
            StoreChannel storeChannel = fs.write(directory.createFile("b"));
            try (PhysicalFlushableLogChannel writeChannel = new PhysicalFlushableLogChannel(storeChannel, buffer)) {

                long initialPosition = writeChannel.position();
                writeCheckpoint(writeChannel, kernelVersion, "b".repeat(1024));
                long recordLength = writeChannel.position() - initialPosition;
                assertThat(recordLength).isEqualTo(expectedRecordLength(kernelVersion));
            }
        }
    }

    @ParameterizedTest
    @KernelVersionSource(atLeast = "5.7")
    void checkpointContainsConsensusIndex(KernelVersion kernelVersion) throws IOException {
        try (var buffer = new HeapScopedBuffer((int) kibiBytes(1), ByteOrder.LITTLE_ENDIAN, INSTANCE)) {
            Path path = directory.createFile("c");
            StoreChannel storeChannel = fs.write(path);
            try (PhysicalFlushableLogChannel writeChannel = new PhysicalFlushableLogChannel(storeChannel, buffer)) {

                long initialPosition = writeChannel.position();
                writeCheckpoint(writeChannel, kernelVersion, "b".repeat(1024));
                long recordLength = writeChannel.position() - initialPosition;
                assertThat(recordLength).isEqualTo(expectedRecordLength(kernelVersion));
            }

            VersionAwareLogEntryReader entryReader = new VersionAwareLogEntryReader(
                    StorageEngineFactory.defaultStorageEngine().commandReaderFactory(),
                    LatestVersions.BINARY_VERSIONS,
                    EmptyMemoryTracker.INSTANCE);
            try (var readChannel = new ReadAheadLogChannel(
                    new PhysicalLogVersionedStoreChannel(
                            fs.read(path), 0, LATEST_LOG_FORMAT, path, EMPTY_ACCESSOR, DatabaseTracer.NULL),
                    NO_MORE_CHANNELS,
                    INSTANCE)) {
                if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_BATCH_CHECKSUM_INTRODUCED)) {
                    verifyCheckpoint2026_11(entryReader, readChannel, kernelVersion);
                } else if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_CONSENSUS_INDEX_INTRODUCED)) {
                    verifyCheckpoint2026_10(entryReader, readChannel, kernelVersion);
                } else if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_POWER_OF_2_IN_ENVELOPES)) {
                    verifyCheckpoint2026_08(entryReader, readChannel, kernelVersion);
                } else if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_NOT_COMPLETED_POSITION_INTRODUCED)) {
                    verifyCheckpoint5_22(entryReader, readChannel, kernelVersion);
                } else if (kernelVersion.isAtLeast(VERSION_APPEND_INDEX_INTRODUCED)) {
                    verifyCheckpoint5_20(entryReader, readChannel, kernelVersion);
                } else {
                    verifyCheckpoint(entryReader, readChannel, kernelVersion);
                }
            }
        }
    }

    private static void writeCheckpoint(WritableChannel channel, KernelVersion kernelVersion, String reason)
            throws IOException {
        var transactionId = new LegacyTransactionId(70, 70, kernelVersion, 80, 90, 10);
        LogPosition logPosition = new LogPosition(100, 200);
        serializationSet(kernelVersion, LatestVersions.BINARY_VERSIONS)
                .select(LogEntryTypeCodes.DETACHED_CHECK_POINT_V5_0)
                .write(channel, checkpointEntry(kernelVersion, reason, transactionId, logPosition));
    }

    private static AbstractVersionAwareLogEntry checkpointEntry(
            KernelVersion kernelVersion, String reason, LegacyTransactionId transactionId, LogPosition logPosition) {
        if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_BATCH_CHECKSUM_INTRODUCED)) {
            return new LogEntryDetachedCheckpointV2026_11(
                    kernelVersion,
                    transactionId.toTransactionId(),
                    new AppendBatchInfo(
                            transactionId.appendIndex(),
                            logPosition,
                            transactionId.consensusIndex(),
                            transactionId.checksum(),
                            DEFAULT_BOOTSTRAP_VERSION),
                    logPosition,
                    1,
                    TEST_STORE_ID,
                    reason,
                    DetachedCheckpointLogEntrySerializerV2026_11.MAX_DESCRIPTION_LENGTH);
        } else if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_CONSENSUS_INDEX_INTRODUCED)) {
            return new LogEntryDetachedCheckpointV2026_10(
                    kernelVersion,
                    transactionId,
                    transactionId.appendIndex(),
                    transactionId.consensusIndex(),
                    logPosition,
                    logPosition,
                    1,
                    TEST_STORE_ID,
                    reason);
        } else if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_POWER_OF_2_IN_ENVELOPES)) {
            return new LogEntryDetachedCheckpointV2026_08(
                    kernelVersion,
                    transactionId,
                    transactionId.appendIndex(),
                    logPosition,
                    logPosition,
                    1,
                    TEST_STORE_ID,
                    reason);
        } else if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_NOT_COMPLETED_POSITION_INTRODUCED)) {
            return new LogEntryDetachedCheckpointV5_22(
                    kernelVersion,
                    transactionId,
                    transactionId.appendIndex(),
                    logPosition,
                    logPosition,
                    1,
                    TEST_STORE_ID,
                    reason);
        } else if (kernelVersion.isAtLeast(VERSION_APPEND_INDEX_INTRODUCED)) {
            return new LogEntryDetachedCheckpointV5_20(
                    kernelVersion,
                    transactionId,
                    transactionId.appendIndex() + 7,
                    logPosition,
                    1,
                    TEST_STORE_ID,
                    reason);
        }
        return new LogEntryDetachedCheckpointV5_0(kernelVersion, transactionId, logPosition, 1, TEST_STORE_ID, reason);
    }

    private LogEntryDetachedCheckpointV5_0 readCheckpoint(
            VersionAwareLogEntryReader entryReader, ReadableLogPositionAwareChannel readChannel) throws IOException {
        return (LogEntryDetachedCheckpointV5_0) entryReader.readLogEntry(readChannel);
    }

    private void verifyCheckpoint2026_11(
            VersionAwareLogEntryReader entryReader,
            ReadableLogPositionAwareChannel readChannel,
            KernelVersion kernelVersion)
            throws IOException {
        LogEntryDetachedCheckpointV2026_11 checkpoint =
                (LogEntryDetachedCheckpointV2026_11) entryReader.readLogEntry(readChannel);

        assertEquals(DETACHED_CHECK_POINT_V5_0, checkpoint.getType());
        assertEquals(kernelVersion, checkpoint.kernelVersion());
        assertEquals(new LogPosition(100, 200), checkpoint.getCheckpointedLogPosition());
        assertEquals(new LogPosition(100, 200), checkpoint.getOldestNotCompletedPosition());
        assertEquals(TEST_STORE_ID, checkpoint.getStoreId());
        assertEquals(new TransactionId(70, 70, 90), checkpoint.getTransactionId());
        assertNotEquals(kernelVersion, DEFAULT_BOOTSTRAP_VERSION);
        assertEquals(
                new AppendBatchInfo(70, new LogPosition(100, 200), 10, 80, DEFAULT_BOOTSTRAP_VERSION),
                checkpoint.getLastBatch());
    }

    private void verifyCheckpoint2026_10(
            VersionAwareLogEntryReader entryReader,
            ReadableLogPositionAwareChannel readChannel,
            KernelVersion kernelVersion)
            throws IOException {
        LogEntryDetachedCheckpointV2026_10 checkpoint =
                (LogEntryDetachedCheckpointV2026_10) entryReader.readLogEntry(readChannel);

        assertEquals(DETACHED_CHECK_POINT_V5_0, checkpoint.getType());
        assertEquals(kernelVersion, checkpoint.kernelVersion());
        assertEquals(new LogPosition(100, 200), checkpoint.getCheckpointedLogPosition());
        assertEquals(new LogPosition(100, 200), checkpoint.getOldestNotCompletedPosition());
        assertEquals(TEST_STORE_ID, checkpoint.getStoreId());
        assertEquals(new LegacyTransactionId(70, 70, kernelVersion, 80, 90, 10), checkpoint.getTransactionId());
        assertEquals(10, checkpoint.getConsensusIndex());
    }

    private void verifyCheckpoint2026_08(
            VersionAwareLogEntryReader entryReader,
            ReadableLogPositionAwareChannel readChannel,
            KernelVersion kernelVersion)
            throws IOException {
        LogEntryDetachedCheckpointV2026_08 checkpoint =
                (LogEntryDetachedCheckpointV2026_08) entryReader.readLogEntry(readChannel);

        assertEquals(DETACHED_CHECK_POINT_V5_0, checkpoint.getType());
        assertEquals(kernelVersion, checkpoint.kernelVersion());
        assertEquals(new LogPosition(100, 200), checkpoint.getCheckpointedLogPosition());
        assertEquals(new LogPosition(100, 200), checkpoint.getOldestNotCompletedPosition());
        assertEquals(TEST_STORE_ID, checkpoint.getStoreId());
        assertEquals(new LegacyTransactionId(70, 70, kernelVersion, 80, 90, 10), checkpoint.getTransactionId());
        assertTrue(checkpoint.consensusIndexInCheckpoint());
    }

    private void verifyCheckpoint5_22(
            VersionAwareLogEntryReader entryReader,
            ReadableLogPositionAwareChannel readChannel,
            KernelVersion kernelVersion)
            throws IOException {
        LogEntryDetachedCheckpointV5_22 checkpoint =
                (LogEntryDetachedCheckpointV5_22) entryReader.readLogEntry(readChannel);

        assertEquals(DETACHED_CHECK_POINT_V5_0, checkpoint.getType());
        assertEquals(kernelVersion, checkpoint.kernelVersion());
        assertEquals(new LogPosition(100, 200), checkpoint.getCheckpointedLogPosition());
        assertEquals(new LogPosition(100, 200), checkpoint.getOldestNotCompletedPosition());
        assertEquals(TEST_STORE_ID, checkpoint.getStoreId());
        assertEquals(new LegacyTransactionId(70, 70, kernelVersion, 80, 90, 10), checkpoint.getTransactionId());
        assertTrue(checkpoint.consensusIndexInCheckpoint());
    }

    private void verifyCheckpoint5_20(
            VersionAwareLogEntryReader entryReader,
            ReadableLogPositionAwareChannel readChannel,
            KernelVersion kernelVersion)
            throws IOException {
        LogEntryDetachedCheckpointV5_20 checkpoint =
                (LogEntryDetachedCheckpointV5_20) entryReader.readLogEntry(readChannel);

        assertEquals(DETACHED_CHECK_POINT_V5_0, checkpoint.getType());
        assertEquals(kernelVersion, checkpoint.kernelVersion());
        assertEquals(new LogPosition(100, 200), checkpoint.getCheckpointedLogPosition());
        assertEquals(TEST_STORE_ID, checkpoint.getStoreId());
        assertEquals(new LegacyTransactionId(70, 70, kernelVersion, 80, 90, 10), checkpoint.getTransactionId());
        assertTrue(checkpoint.consensusIndexInCheckpoint());
    }

    private void verifyCheckpoint(
            VersionAwareLogEntryReader entryReader,
            ReadableLogPositionAwareChannel readChannel,
            KernelVersion kernelVersion)
            throws IOException {
        LogEntryDetachedCheckpointV5_0 checkpoint = readCheckpoint(entryReader, readChannel);

        assertEquals(DETACHED_CHECK_POINT_V5_0, checkpoint.getType());
        assertEquals(kernelVersion, checkpoint.kernelVersion());
        assertEquals(new LogPosition(100, 200), checkpoint.getCheckpointedLogPosition());
        assertEquals(TEST_STORE_ID, checkpoint.getStoreId());
        assertEquals(new LegacyTransactionId(70, 70, kernelVersion, 80, 90, 10), checkpoint.getTransactionId());
        assertTrue(checkpoint.consensusIndexInCheckpoint());
    }
}
