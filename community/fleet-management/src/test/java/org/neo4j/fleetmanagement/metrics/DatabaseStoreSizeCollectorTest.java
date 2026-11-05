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
package org.neo4j.fleetmanagement.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.fleetmanagement.communication.model.DataPoint;
import org.neo4j.fleetmanagement.utils.Logger;
import org.neo4j.io.fs.DefaultFileSystemAbstraction;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.logging.Log;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.scheduler.JobMonitoringParams;
import org.neo4j.scheduler.JobScheduler;

class DatabaseStoreSizeCollectorTest {
    @TempDir
    Path home;

    @BeforeAll
    static void beforeAll() {
        Logger.initLogger(mock(Log.class));
    }

    @Test
    void collectsDatabaseDirectorySizes() throws IOException {
        var databaseDirectory = Files.createDirectories(home.resolve("data/databases/neo4j"));
        write(databaseDirectory.resolve("neostore"), 1);
        write(databaseDirectory.resolve("neostore.nodestore.db"), 4);
        var transactionLogsDirectory = Files.createDirectories(home.resolve("transactions/neo4j"));
        write(transactionLogsDirectory.resolve("neostore.transaction.db.0"), 5);

        var data = collect(collector(() -> List.of("neo4j")));

        assertThat(data)
                .containsEntry(
                        DatabaseStoreSizeCollector.MetricNames.DISK_DATA_USED.metricName, List.of(point("neo4j", 5)))
                .containsEntry(
                        DatabaseStoreSizeCollector.MetricNames.DISK_TRANSACTIONS_USED.metricName,
                        List.of(point("neo4j", 5)))
                .doesNotContainKeys(
                        "fleet_management_neo4j_store_size_nodestore",
                        "fleet_management_neo4j_store_size_propertystore",
                        "fleet_management_neo4j_store_size_relationshipstore");
    }

    @Test
    void skipsDatabasesWithoutDirectory() {
        var data = collect(collector(() -> List.of("missing")));

        assertThat(data).isEmpty();
    }

    @Test
    void collectDoesNotTouchTheFileSystemBeforeTheFirstRefresh() {
        var fs = mock(FileSystemAbstraction.class);
        var collector = new DatabaseStoreSizeCollector(config(), fs, () -> List.of("neo4j"), mock(JobScheduler.class));

        Map<String, List<DataPoint>> data = new HashMap<>();
        collector.collect(data);

        assertThat(data).isEmpty();
        verifyNoInteractions(fs);
    }

    @Test
    void failedRefreshKeepsThePreviousSnapshot() throws IOException {
        var databaseDirectory = Files.createDirectories(home.resolve("data/databases/neo4j"));
        write(databaseDirectory.resolve("neostore"), 1);
        write(databaseDirectory.resolve("neostore.nodestore.db"), 4);
        var names = new AtomicReference<Collection<String>>(List.of("neo4j"));
        Supplier<Collection<String>> supplier = () -> {
            var current = names.get();
            if (current == null) {
                throw new IllegalStateException("database listing failed");
            }
            return current;
        };
        var collector = collector(supplier);
        collector.refresh();
        names.set(null);

        collector.refresh();

        assertThat(collect(collector))
                .containsEntry(
                        DatabaseStoreSizeCollector.MetricNames.DISK_DATA_USED.metricName, List.of(point("neo4j", 5)));
    }

    @Test
    void staleSnapshotIsNotCollected() throws IOException {
        var databaseDirectory = Files.createDirectories(home.resolve("data/databases/neo4j"));
        write(databaseDirectory.resolve("neostore"), 1);
        write(databaseDirectory.resolve("neostore.nodestore.db"), 4);
        var now = new AtomicLong(1_000L);
        var collector = new DatabaseStoreSizeCollector(
                config(),
                new DefaultFileSystemAbstraction(),
                () -> List.of("neo4j"),
                mock(JobScheduler.class),
                now::get);
        collector.refresh();
        assertThat(read(collector)).isNotEmpty();

        now.addAndGet(TimeUnit.MINUTES.toMillis(16));

        assertThat(read(collector)).isEmpty();
    }

    @Test
    void startDoesNotScheduleTheRefreshJob() {
        var scheduler = mock(JobScheduler.class);
        var collector = new DatabaseStoreSizeCollector(
                config(), new DefaultFileSystemAbstraction(), () -> List.of("neo4j"), scheduler);

        collector.start();

        verifyNoInteractions(scheduler);
    }

    @Test
    void schedulesRecurringRefreshWhenReportingStartsAndCancelsWhenReportingStops() {
        var scheduler = mock(JobScheduler.class);
        var handle = mock(JobHandle.class);
        when(scheduler.scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        any(Runnable.class),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS)))
                .thenReturn(handle);
        var collector = new DatabaseStoreSizeCollector(
                config(), new DefaultFileSystemAbstraction(), () -> List.of("neo4j"), scheduler);

        collector.startReporting();
        collector.stopReporting();

        verify(scheduler)
                .scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        any(Runnable.class),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS));
        verify(handle).cancel();
    }

    @Test
    void startReportingIsIdempotentWhileReportingIsRunning() {
        var scheduler = mock(JobScheduler.class);
        var handle = mock(JobHandle.class);
        when(scheduler.scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        any(Runnable.class),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS)))
                .thenReturn(handle);
        var collector = new DatabaseStoreSizeCollector(
                config(), new DefaultFileSystemAbstraction(), () -> List.of("neo4j"), scheduler);

        collector.startReporting();
        collector.startReporting();

        verify(scheduler)
                .scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        any(Runnable.class),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS));
    }

    @Test
    void reschedulesTheRefreshJobWhenReportingRestarts() {
        var scheduler = mock(JobScheduler.class);
        var firstHandle = mock(JobHandle.class);
        var secondHandle = mock(JobHandle.class);
        when(scheduler.scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        any(Runnable.class),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS)))
                .thenReturn(firstHandle, secondHandle);
        var collector = new DatabaseStoreSizeCollector(
                config(), new DefaultFileSystemAbstraction(), () -> List.of("neo4j"), scheduler);

        collector.startReporting();
        collector.stopReporting();
        collector.startReporting();

        verify(scheduler, times(2))
                .scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        any(Runnable.class),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS));
        verify(firstHandle).cancel();
        verify(secondHandle, never()).cancel();
    }

    @Test
    void stopIsTerminalAndPreventsLaterReportingStarts() {
        var scheduler = mock(JobScheduler.class);
        var collector = new DatabaseStoreSizeCollector(
                config(), new DefaultFileSystemAbstraction(), () -> List.of("neo4j"), scheduler);

        collector.stop();
        collector.startReporting();

        verifyNoInteractions(scheduler);
    }

    @Test
    void supersededScanIsIgnoredWhenReportingRestarts() throws IOException {
        var databaseDirectory = Files.createDirectories(home.resolve("data/databases/neo4j"));
        write(databaseDirectory.resolve("neostore"), 1);
        write(databaseDirectory.resolve("neostore.nodestore.db"), 4);
        var scheduler = mock(JobScheduler.class);
        when(scheduler.scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        any(Runnable.class),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS)))
                .thenReturn(mock(JobHandle.class));
        var collector = new DatabaseStoreSizeCollector(
                config(), new DefaultFileSystemAbstraction(), () -> List.of("neo4j"), scheduler);
        collector.startReporting();
        collector.stopReporting();
        collector.startReporting();
        var scans = ArgumentCaptor.forClass(Runnable.class);
        verify(scheduler, times(2))
                .scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        scans.capture(),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS));

        scans.getAllValues().get(0).run();
        assertThat(read(collector)).isEmpty();

        scans.getAllValues().get(1).run();
        assertThat(read(collector)).isNotEmpty();
    }

    @Test
    void scanInProgressWhenReportingRestartsYieldsNothing() throws Exception {
        var databaseDirectory = Files.createDirectories(home.resolve("data/databases/neo4j"));
        write(databaseDirectory.resolve("neostore"), 1);
        write(databaseDirectory.resolve("neostore.nodestore.db"), 4);
        var scheduler = mock(JobScheduler.class);
        var scans = new ArrayList<Runnable>();
        when(scheduler.scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        any(Runnable.class),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS)))
                .thenAnswer(invocation -> {
                    scans.add(invocation.getArgument(2, Runnable.class));
                    return mock(JobHandle.class);
                });
        var blockedFs = new BlockedFileSizeFileSystem();
        var collector = new DatabaseStoreSizeCollector(config(), blockedFs, () -> List.of("neo4j"), scheduler);
        collector.startReporting();

        var supersededScan = new Thread(scans.get(0)::run);
        supersededScan.start();
        try {
            assertThat(blockedFs.scanEntered.await(10, TimeUnit.SECONDS)).isTrue();
            collector.stopReporting();
            collector.startReporting();
        } finally {
            blockedFs.releaseScan.countDown();
            supersededScan.join(10_000);
        }

        assertThat(read(collector)).isEmpty();

        scans.get(1).run();
        assertThat(read(collector)).isNotEmpty();
    }

    @Test
    void refreshDoesNothingAfterStop() throws IOException {
        var databaseDirectory = Files.createDirectories(home.resolve("data/databases/neo4j"));
        write(databaseDirectory.resolve("neostore"), 1);
        write(databaseDirectory.resolve("neostore.nodestore.db"), 4);
        var collector = collector(() -> List.of("neo4j"));

        collector.stop();
        collector.refresh();

        assertThat(collect(collector)).isEmpty();
    }

    private Map<String, List<DataPoint>> collect(DatabaseStoreSizeCollector collector) {
        collector.refresh();
        return read(collector);
    }

    private Map<String, List<DataPoint>> read(DatabaseStoreSizeCollector collector) {
        Map<String, List<DataPoint>> data = new HashMap<>();
        collector.collect(data);
        return data;
    }

    private DatabaseStoreSizeCollector collector(Supplier<Collection<String>> databaseNames) {
        return new DatabaseStoreSizeCollector(
                config(), new DefaultFileSystemAbstraction(), databaseNames, mock(JobScheduler.class));
    }

    private Config config() {
        return Config.newBuilder()
                .set(GraphDatabaseSettings.neo4j_home, home)
                .set(GraphDatabaseSettings.data_directory, home.resolve("data"))
                .set(GraphDatabaseSettings.transaction_logs_root_path, home.resolve("transactions"))
                .build();
    }

    private static void write(Path file, int bytes) throws IOException {
        Files.write(file, new byte[bytes]);
    }

    private static DataPoint point(String database, double value) {
        return new DataPoint(Map.of("database", database), value);
    }

    /** Blocks the first file size read of every scan until released, so a scan can be caught mid-walk. */
    private static final class BlockedFileSizeFileSystem extends DefaultFileSystemAbstraction {
        private final CountDownLatch scanEntered = new CountDownLatch(1);
        private final CountDownLatch releaseScan = new CountDownLatch(1);

        @Override
        public long getFileSize(Path fileName) throws IOException {
            scanEntered.countDown();
            try {
                releaseScan.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
            return super.getFileSize(fileName);
        }
    }
}
