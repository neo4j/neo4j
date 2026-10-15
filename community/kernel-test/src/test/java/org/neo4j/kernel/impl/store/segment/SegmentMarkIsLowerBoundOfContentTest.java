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
package org.neo4j.kernel.impl.store.segment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.RETURNS_MOCKS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.io.pagecache.context.FixedVersionContextSupplier.EMPTY_CONTEXT_SUPPLIER;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;
import static org.neo4j.test.LatestVersions.LATEST_KERNEL_VERSION;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.IOController;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.segment.PageCacheSegmentTracker;
import org.neo4j.io.pagecache.tracing.DefaultPageCacheTracer;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.database.DatabaseTracers;
import org.neo4j.kernel.impl.transaction.tracing.DatabaseTracer;
import org.neo4j.logging.NullLog;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.monitoring.DatabaseHealth;
import org.neo4j.monitoring.HealthEventGenerator;
import org.neo4j.storageengine.api.ClosedBatchMetadata;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.time.Clocks;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.checkpoint.CheckPointThreshold;
import org.neo4j.wal.checkpoint.CheckPointerImpl;
import org.neo4j.wal.checkpoint.CheckpointAppender;
import org.neo4j.wal.checkpoint.CheckpointFile;
import org.neo4j.wal.checkpoint.SimpleTriggerInfo;
import org.neo4j.wal.checkpoint.StoreCopyCheckPointMutex;
import org.neo4j.wal.pruning.LogPruning;

@TestDirectoryExtension
class SegmentMarkIsLowerBoundOfContentTest {
    private static final String STORE_FILE = "block.x1.db";
    private static final long SERVER_FIRST_CHECKPOINT = 120;
    private static final long TX_FLUSHED_DURING_FIRST_CHECKPOINT = 130;
    private static final long SERVER_SECOND_CHECKPOINT = 140;
    private static final long CLIENT_CHECKPOINT = 125;
    private static final LogPosition LOG_POSITION = new LogPosition(1, 128);
    private static final StoreId STORE_ID = new StoreId(1, 2, "engine-1", "format-1", 3, 4);

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    private final AtomicLong lastClosedAppendIndex = new AtomicLong();
    private final AtomicBoolean flushWritesSegment = new AtomicBoolean();
    private Path databaseDirectory;
    private Path segmentZero;
    private PageCacheSegmentTracker segmentTracker;
    private SegmentedStoreMetadataService serverMetadataService;
    private DatabaseLayout databaseLayout;

    @BeforeEach
    void setUp() {
        databaseDirectory = directory.directory("server");
        segmentZero = StoreFile.segmentPath(databaseDirectory.resolve(STORE_FILE), 0);
        databaseLayout = mock(DatabaseLayout.class);
        when(databaseLayout.databaseDirectory()).thenReturn(databaseDirectory);
        when(databaseLayout.segmentsMetadata()).thenReturn(databaseDirectory.resolve("block.segments.metadata"));
        segmentTracker = new PageCacheSegmentTracker(databaseDirectory);
        serverMetadataService = new SegmentedStoreMetadataService(
                fs,
                databaseLayout,
                STORE_ID,
                segmentTracker,
                EmptyMemoryTracker.INSTANCE,
                new DatabaseHealth(HealthEventGenerator.NO_OP, NullLog.getInstance()),
                NullLog.getInstance());
    }

    @Test
    void segmentFlushedAboveCheckpointIndexIsStampedWithLastAppendIndex() throws Exception {
        var checkPointer = checkPointer();

        lastClosedAppendIndex.set(SERVER_FIRST_CHECKPOINT);
        flushWritesSegment.set(true);
        checkPointer.forceCheckPoint(new SimpleTriggerInfo("first"));

        var serverState = serverMetadataService.segmentsMetadata();
        assertThat(serverState.lastCheckpointAppendIndex()).isEqualTo(SERVER_FIRST_CHECKPOINT);
        assertThat(marksOf(serverState, STORE_FILE)).containsExactly(TX_FLUSHED_DURING_FIRST_CHECKPOINT);
    }

    @Test
    void differenceFilterMustShipSegmentWhoseContentIsAboveClientCheckpoint() throws Exception {
        var checkPointer = checkPointer();

        lastClosedAppendIndex.set(SERVER_FIRST_CHECKPOINT);
        flushWritesSegment.set(true);
        checkPointer.forceCheckPoint(new SimpleTriggerInfo("first"));

        lastClosedAppendIndex.set(SERVER_SECOND_CHECKPOINT);
        flushWritesSegment.set(false);
        checkPointer.forceCheckPoint(new SimpleTriggerInfo("second"));

        var serverState = serverMetadataService.segmentsMetadata();
        assertThat(serverState.lastCheckpointAppendIndex()).isEqualTo(SERVER_SECOND_CHECKPOINT);
        assertThat(marksOf(serverState, STORE_FILE)).containsExactly(TX_FLUSHED_DURING_FIRST_CHECKPOINT);

        var clientState = new SegmentsMetadata(
                CLIENT_CHECKPOINT, List.of(new FileSegmentsMetadata(STORE_FILE, new long[] {CLIENT_CHECKPOINT})));

        var shipped = serverState.differenceFilter(clientState, databaseLayout).filter(List.of(segmentZero));

        assertThat(shipped).containsExactly(segmentZero);
    }

    private void flushAndForce() {
        if (flushWritesSegment.get()) {
            var fileTracker = segmentTracker.createFileSegmentTracer(databaseDirectory.resolve(STORE_FILE));
            fileTracker.segmentCount(1);
            lastClosedAppendIndex.set(TX_FLUSHED_DURING_FIRST_CHECKPOINT);
            fileTracker.segmentChanged(0);
        }
    }

    private CheckPointerImpl checkPointer() {
        var logMetadataProvider = mock(LogMetadataProvider.class);
        when(logMetadataProvider.kernelVersion()).thenReturn(LATEST_KERNEL_VERSION);
        when(logMetadataProvider.getLastClosedBatch())
                .thenAnswer(ignored -> new ClosedBatchMetadata(
                        lastClosedAppendIndex.get(),
                        LATEST_KERNEL_VERSION,
                        LOG_POSITION,
                        UNKNOWN_CONSENSUS_INDEX,
                        UNKNOWN_CHECKSUM));
        when(logMetadataProvider.getLastAppendIndex()).thenAnswer(ignored -> lastClosedAppendIndex.get());
        when(logMetadataProvider.getHighestEverClosedTransaction())
                .thenAnswer(ignored -> new TransactionId(lastClosedAppendIndex.get(), lastClosedAppendIndex.get(), 1));

        var checkpointFile = mock(CheckpointFile.class);
        when(checkpointFile.getCheckpointAppender()).thenReturn(mock(CheckpointAppender.class));
        var databaseTracers = mock(DatabaseTracers.class);
        when(databaseTracers.getDatabaseTracer()).thenReturn(mock(DatabaseTracer.class, RETURNS_MOCKS));
        when(databaseTracers.getPageCacheTracer()).thenReturn(PageCacheTracer.NULL);

        return new CheckPointerImpl(
                logMetadataProvider,
                mock(CheckPointThreshold.class),
                (flushEvent, asyncBlockAccessor, cursorContext) -> flushAndForce(),
                mock(LogPruning.class),
                checkpointFile,
                mock(DatabaseHealth.class),
                NullLogProvider.getInstance(),
                databaseTracers,
                new StoreCopyCheckPointMutex(),
                new CursorContextFactory(new DefaultPageCacheTracer(), EMPTY_CONTEXT_SUPPLIER),
                Clocks.fakeClock(),
                IOController.DISABLED,
                EmptyMemoryTracker.INSTANCE,
                serverMetadataService,
                Config.defaults());
    }

    private static long[] marksOf(SegmentsMetadata metadata, String file) {
        return metadata.filesMetadata().stream()
                .filter(fileMetadata -> fileMetadata.name().equals(file))
                .findFirst()
                .orElseThrow()
                .segmentAppendIndexes();
    }
}
