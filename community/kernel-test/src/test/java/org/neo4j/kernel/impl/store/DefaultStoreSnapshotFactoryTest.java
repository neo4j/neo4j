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
package org.neo4j.kernel.impl.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.collection.Dependencies.dependenciesOf;
import static org.neo4j.kernel.impl.store.segment.SegmentsMetadata.EMPTY_SEGMENTS_METADATA;
import static org.neo4j.storageengine.AppendIndexProvider.UNKNOWN_APPEND_INDEX;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TRANSACTION_ID;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;
import static org.neo4j.test.LatestVersions.LATEST_KERNEL_VERSION;
import static org.neo4j.test.LatestVersions.LATEST_LOG_FORMAT;
import static org.neo4j.wal.entry.LogHeader.UNSPECIFIED_CREATION_TIME;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.availability.DatabaseAvailabilityGuard;
import org.neo4j.kernel.database.Database;
import org.neo4j.kernel.impl.store.segment.FileSegmentsMetadata;
import org.neo4j.kernel.impl.store.segment.FixedSegmentMetadataService;
import org.neo4j.kernel.impl.store.segment.SegmentsMetadata;
import org.neo4j.logging.internal.DatabaseLogProvider;
import org.neo4j.storageengine.api.SegmentsFilter;
import org.neo4j.storageengine.api.StoreIdentifier;
import org.neo4j.storageengine.api.StoreResource;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.wal.LogFile;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.WALService;
import org.neo4j.wal.checkpoint.CheckPointer;
import org.neo4j.wal.checkpoint.LatestCheckpointInfo;
import org.neo4j.wal.checkpoint.StoreCopyCheckPointMutex;

@TestDirectoryExtension
class DefaultStoreSnapshotFactoryTest {
    @Inject
    public TestDirectory testDirectory;

    private DefaultStoreSnapshotFactory defaultStoreSnapshotFactory;
    private DatabaseLayout databaseLayout;
    private StoreFileListing.Builder fileListingBuilder;
    private StoreCopyCheckPointMutex storeCopyCheckPointMutex;
    private CheckPointer checkPointer;
    private Database database;

    @BeforeEach
    void setUp() throws IOException {
        database = mock(Database.class);
        fileListingBuilder = mock(StoreFileListing.Builder.class, CALLS_REAL_METHODS);
        databaseLayout = DatabaseLayout.ofFlat(testDirectory.directory("neo4j", "data", "databases"));
        when(database.getDatabaseLayout()).thenReturn(databaseLayout);
        var availabilityGuard = mock(DatabaseAvailabilityGuard.class);
        when(availabilityGuard.isAvailable()).thenReturn(true);
        var storeFileListing = mock(StoreFileListing.class);
        when(storeFileListing.builder()).thenReturn(fileListingBuilder);
        when(database.getStoreFileListing()).thenReturn(storeFileListing);
        when(database.getInternalLogProvider()).thenReturn(DatabaseLogProvider.nullDatabaseLogProvider());
        checkPointer = mock(CheckPointer.class);
        when(checkPointer.latestCheckPointInfo())
                .thenReturn(new LatestCheckpointInfo(
                        KernelVersion.EARLIEST,
                        UNKNOWN_TRANSACTION_ID,
                        UNKNOWN_APPEND_INDEX,
                        new LogPosition(1, 1),
                        UNKNOWN_CONSENSUS_INDEX,
                        UNKNOWN_CHECKSUM));
        WALService walService = mock(WALService.class);
        LogFile logFile = mock(LogFile.class);
        when(logFile.extractHeader(1))
                .thenReturn(LATEST_LOG_FORMAT.newHeader(
                        1,
                        1,
                        1,
                        StoreIdentifier.UNKNOWN,
                        1,
                        1,
                        LATEST_KERNEL_VERSION,
                        UNSPECIFIED_CREATION_TIME,
                        UNKNOWN_TX_ID));
        when(walService.getLogFile()).thenReturn(logFile);
        when(database.getDependencyResolver()).thenReturn(dependenciesOf(checkPointer, walService));
        when(database.getDatabaseAvailabilityGuard()).thenReturn(availabilityGuard);
        storeCopyCheckPointMutex = new StoreCopyCheckPointMutex();
        when(database.getStoreCopyCheckPointMutex()).thenReturn(storeCopyCheckPointMutex);
        defaultStoreSnapshotFactory = new DefaultStoreSnapshotFactory(database, testDirectory.getFileSystem());
    }

    @Test
    void shouldHandleEmptyListOfFilesForEachType() throws Exception {
        setExpectedFiles(new Path[0]);
        var prepareStoreCopyFiles =
                defaultStoreSnapshotFactory.createStoreSnapshot().get();
        var files = prepareStoreCopyFiles.recoverableFiles();
        var atomicFilesSnapshotLength =
                prepareStoreCopyFiles.unrecoverableFiles().count();
        assertEquals(0, files.length);
        assertEquals(0, atomicFilesSnapshotLength);
    }

    private void setExpectedFiles(Path[] expectedFiles) throws IOException {
        var segmentsFilter = new AtomicReference<SegmentsFilter>(SegmentsFilter.ALL);
        doAnswer(invocation -> {
                    segmentsFilter.set(invocation.getArgument(0));
                    return fileListingBuilder;
                })
                .when(fileListingBuilder)
                .includeReplayableStorageFiles(any(SegmentsFilter.class));
        doAnswer(invocation -> Iterators.asResourceIterator(
                        segmentsFilter.get().filter(List.of(expectedFiles)).iterator()))
                .when(fileListingBuilder)
                .build();
    }

    @Test
    void shouldReturnExpectedListOfFileNamesForEachType() throws Exception {
        // given
        var expectedFiles = new Path[] {
            databaseLayout.file("a").baseSegment(), databaseLayout.file("b").baseSegment()
        };
        setExpectedFiles(expectedFiles);

        // when
        var prepareStoreCopyFiles =
                defaultStoreSnapshotFactory.createStoreSnapshot().get();
        var files = prepareStoreCopyFiles.recoverableFiles();
        var atomicFilesSnapshot = prepareStoreCopyFiles.unrecoverableFiles().toArray(StoreResource[]::new);

        // then
        var expectedFilesConverted = Arrays.stream(expectedFiles).toArray(Path[]::new);
        var expectedAtomicFilesConverted = Arrays.stream(expectedFiles)
                .map(f -> new StoreResource(f, getRelativePath(f), testDirectory.getFileSystem()))
                .toArray(StoreResource[]::new);
        assertArrayEquals(expectedFilesConverted, files);
        assertEquals(expectedAtomicFilesConverted.length, atomicFilesSnapshot.length);
        for (var i = 0; i < expectedAtomicFilesConverted.length; i++) {
            StoreResource expected = expectedAtomicFilesConverted[i];
            StoreResource actual = atomicFilesSnapshot[i];
            var relativePath = databaseLayout.databaseDirectory().relativize(actual.path());
            assertEquals(expected.relativePath(), relativePath.toString());
        }
    }

    @Test
    void shouldPartitionRecoverableFilesByRequestedSegmentState() throws Exception {
        var baseFile = databaseLayout.file("block.x1.db").baseSegment();
        var expectedFiles = new Path[] {baseFile, StoreFile.segmentPath(baseFile, 1)};
        setExpectedFiles(expectedFiles);
        defaultStoreSnapshotFactory = new DefaultStoreSnapshotFactory(
                database,
                testDirectory.getFileSystem(),
                new FixedSegmentMetadataService(new SegmentsMetadata(
                        9, List.of(new FileSegmentsMetadata("block.x1.db", new long[] {3, 7})))));
        var requestedSegmentState =
                new SegmentsMetadata(5, List.of(new FileSegmentsMetadata("block.x1.db", new long[] {3, 5})));

        try (var snapshot = defaultStoreSnapshotFactory
                .createStoreSnapshot(requestedSegmentState)
                .get()) {
            assertArrayEquals(new Path[] {expectedFiles[1]}, snapshot.recoverableFiles());
        }
    }

    @Test
    void shouldNotFilterRecoverableFilesWithoutRequestedSegmentState() throws Exception {
        var expectedFiles = new Path[] {databaseLayout.file("block.x1.db").baseSegment()};
        setExpectedFiles(expectedFiles);

        try (var snapshot = defaultStoreSnapshotFactory
                .createStoreSnapshot(EMPTY_SEGMENTS_METADATA)
                .get()) {
            assertArrayEquals(expectedFiles, snapshot.recoverableFiles());
        }
    }

    @Test
    void shouldReleaseMutexAndResourcesOnSnapshotFailure() throws IOException {
        // given
        doThrow(RuntimeException.class).when(fileListingBuilder).build();

        // when
        assertThatThrownBy(
                        () -> defaultStoreSnapshotFactory.createStoreSnapshot().get())
                .isInstanceOf(RuntimeException.class);

        // then it should now be possible to acquire the checkpoint mutex
        var checkpointMutex = storeCopyCheckPointMutex.tryCheckPoint();
        assertThat(checkpointMutex).isNotNull();
        checkpointMutex.close();
    }

    private String getRelativePath(Path f) {
        return databaseLayout.databaseDirectory().relativize(f).toString();
    }
}
