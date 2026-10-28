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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;

import java.io.IOException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.DatabaseConfig;
import org.neo4j.internal.nativeimpl.NativeAccessProvider;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.filename.SequentialFileNameHelper;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.StoreIdentifier;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.time.FakeClock;
import org.neo4j.wal.StoreChannelNativeAccessor;
import org.neo4j.wal.pruning.ThresholdFactory;

@TestDirectoryExtension
class EnvelopeLogFilesRangeReaderTest {
    private static final byte NON_TRANSACTION_CONTENT_TYPE = 8;

    @Inject
    TestDirectory testDirectory;

    @Inject
    FileSystemAbstraction fs;

    private EnvelopedWALService walService;
    private EnvelopeLogFilesRangeReader reader;
    private long firstTransaction;
    private long firstNonTransaction;
    private long secondTransaction;
    private long secondNonTransaction;
    private long lastNonTransaction;

    @BeforeEach
    void setUp() throws IOException {
        walService = new EnvelopedWALService(
                new LogsRepository(fs, new SequentialFileNameHelper(testDirectory.homePath(), "merged.log")),
                new BaseLogHeaderFactory(
                        new DatabaseConfig(DatabaseConfig.defaults()),
                        LatestVersions.LATEST_KERNEL_VERSION,
                        StoreIdentifier.newStoreIdentifier(12345),
                        new FakeClock()),
                256,
                2,
                3,
                EmptyMemoryTracker.INSTANCE,
                ThresholdFactory.PRUNE_ALL,
                new StoreChannelNativeAccessor(
                        fs, NativeAccessProvider.getNativeAccess(), NullLogProvider.getInstance(), s -> {}),
                NullLogProvider.getInstance());
        walService.init();
        reader = new EnvelopeLogFilesRangeReader(walService, NullLogProvider.getInstance());

        // three files: [tx 1, non-tx] [tx 2, non-tx] [non-tx]
        firstTransaction = writeTransaction(1);
        firstNonTransaction = writeNonTransaction();
        walService.getLogFile().forceRotate();
        secondTransaction = writeTransaction(2);
        secondNonTransaction = writeNonTransaction();
        walService.getLogFile().forceRotate();
        lastNonTransaction = writeNonTransaction();
        walService.getLogFile().currentWriteChannel().prepareForFlush().flush();
    }

    @AfterEach
    void tearDown() throws Exception {
        walService.shutdown();
    }

    @Test
    void shouldReportMaxTxIdUpToAndIncludingEachEntry() throws IOException {
        assertThat(reader.entryState(firstTransaction).maxTxId()).isEqualTo(1);
        assertThat(reader.entryState(firstNonTransaction).maxTxId()).isEqualTo(1);
        assertThat(reader.entryState(secondTransaction).maxTxId()).isEqualTo(2);
        assertThat(reader.entryState(secondNonTransaction).maxTxId()).isEqualTo(2);
        assertThat(reader.entryState(lastNonTransaction).maxTxId()).isEqualTo(2);
    }

    @Test
    void shouldReportUnknownMaxTxIdBeforeFirstEntry() throws IOException {
        assertThat(reader.entryState(-1).maxTxId()).isEqualTo(UNKNOWN_TX_ID);
    }

    @Test
    void shouldReportMaxTxIdOfPrunedEntryPrecedingTheLogFromItsHeader() throws IOException {
        pruneFirstFile();

        assertThat(reader.entryState(firstNonTransaction).maxTxId()).isEqualTo(1);
    }

    @Test
    void shouldFailWhenNeitherEntryNorFollowingEntryCanBeFound() throws IOException {
        walService.prune(lastNonTransaction);
        assertOldestFileFollows(secondNonTransaction);

        assertThatThrownBy(() -> reader.entryState(firstNonTransaction).maxTxId())
                .isInstanceOf(IOException.class)
                .hasMessageContaining("unable to determine the term and max txId");
    }

    private void pruneFirstFile() throws IOException {
        walService.prune(secondTransaction);
        assertOldestFileFollows(firstNonTransaction);
    }

    private void assertOldestFileFollows(long appendIndex) throws IOException {
        try (var files = walService.logFilesMetadata()) {
            assertThat(files.next()).isTrue();
            assertThat(files.get().logHeader().getLastAppendIndex()).isEqualTo(appendIndex);
        }
    }

    private long writeTransaction(long txId) throws IOException {
        var channel = walService.getLogFile().currentWriteChannel();
        channel.putTxId(txId);
        return writeEntry(channel, LogEnvelopeHeader.KERNEL_CONTENT_TYPE);
    }

    private long writeNonTransaction() throws IOException {
        return writeEntry(walService.getLogFile().currentWriteChannel(), NON_TRANSACTION_CONTENT_TYPE);
    }

    private static long writeEntry(EnvelopeWriteChannel channel, byte contentType) throws IOException {
        var data = new byte[8];
        channel.beginChecksumForWriting();
        channel.putVersion(LatestVersions.LATEST_KERNEL_VERSION.version());
        channel.putContentType(contentType);
        channel.put(data, data.length);
        channel.endCurrentEntry();
        return channel.currentIndex();
    }
}
