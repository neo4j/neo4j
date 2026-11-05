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

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.neo4j.configuration.Config;
import org.neo4j.fleetmanagement.communication.model.DataPoint;
import org.neo4j.fleetmanagement.utils.Logger;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.scheduler.JobMonitoringParams;
import org.neo4j.scheduler.JobScheduler;

/**
 * Collects per-database data and transaction-log directory sizes from the filesystem.
 * The scanning runs as a recurring background job so it never blocks the Fleet Management reporting
 * thread; {@link #collect(Map)} only copies the last completed snapshot.
 */
public class DatabaseStoreSizeCollector implements ICollector {
    public enum MetricNames {
        DISK_DATA_USED("fleet_management_neo4j_disk_data_used"),
        DISK_TRANSACTIONS_USED("fleet_management_neo4j_disk_transactions_used");

        public final String metricName;

        MetricNames(String metricName) {
            this.metricName = metricName;
        }
    }

    private static final long INITIAL_DELAY_MILLIS = Duration.ofMinutes(1).toMillis();
    private static final long REFRESH_INTERVAL_MILLIS = Duration.ofMinutes(5).toMillis();
    private static final long MAX_SNAPSHOT_AGE_MILLIS = Duration.ofMinutes(15).toMillis();

    private final Config config;
    private final FileSystemAbstraction fs;
    private final Supplier<Collection<String>> databaseNames;
    private final JobScheduler jobScheduler;
    private final LongSupplier clock;

    private volatile Snapshot snapshot;
    private volatile long generation;
    private volatile boolean terminated;
    private JobHandle<?> refreshHandle;

    public DatabaseStoreSizeCollector(
            Config config,
            FileSystemAbstraction fs,
            Supplier<Collection<String>> databaseNames,
            JobScheduler jobScheduler) {
        this(config, fs, databaseNames, jobScheduler, System::currentTimeMillis);
    }

    DatabaseStoreSizeCollector(
            Config config,
            FileSystemAbstraction fs,
            Supplier<Collection<String>> databaseNames,
            JobScheduler jobScheduler,
            LongSupplier clock) {
        this.config = config;
        this.fs = fs;
        this.databaseNames = databaseNames;
        this.jobScheduler = jobScheduler;
        this.clock = clock;
    }

    @Override
    public synchronized void start() {
        // Scheduling happens in startReporting(), so that no scanning runs before metrics reporting is active
    }

    @Override
    public synchronized void startReporting() {
        if (terminated || refreshHandle != null) {
            return;
        }
        var scanGeneration = ++generation;
        refreshHandle = jobScheduler.scheduleRecurring(
                Group.FILE_IO_HELPER,
                JobMonitoringParams.systemJob("Update of database store sizes"),
                () -> refresh(scanGeneration),
                INITIAL_DELAY_MILLIS,
                REFRESH_INTERVAL_MILLIS,
                TimeUnit.MILLISECONDS);
    }

    @Override
    public synchronized void stopReporting() {
        generation++;
        cancelRefreshHandle();
    }

    @Override
    public synchronized void stop() {
        terminated = true;
        generation++;
        cancelRefreshHandle();
    }

    private void cancelRefreshHandle() {
        var handle = refreshHandle;
        refreshHandle = null;
        if (handle != null) {
            handle.cancel();
        }
    }

    @Override
    public void collect(Map<String, List<DataPoint>> data) {
        var current = snapshot;
        if (current == null || clock.getAsLong() - current.computedAt() > MAX_SNAPSHOT_AGE_MILLIS) {
            return;
        }
        current.metrics()
                .forEach((name, points) ->
                        data.computeIfAbsent(name, k -> new ArrayList<>()).addAll(points));
    }

    /**
     * Runs one scan of the current generation; production scans run via the scheduled job of a specific generation.
     */
    void refresh() {
        refresh(generation);
    }

    private void refresh(long scanGeneration) {
        if (isCancelled(scanGeneration)) {
            return;
        }
        try {
            var metrics = immutable(collectDatabaseMetrics(scanGeneration));
            publish(metrics, scanGeneration);
        } catch (ScanCancelledException e) {
            // Reporting restarted or stopped while scanning; keep the previous snapshot
        } catch (Exception e) {
            Logger.getFleetManagerLogger().debug("Failed to refresh database store sizes: %s", e.getMessage());
        }
    }

    private void publish(Map<String, List<DataPoint>> metrics, long scanGeneration) {
        // Synchronized against the lifecycle methods so a generation bump cannot interleave with this check
        synchronized (this) {
            if (!isCancelled(scanGeneration)) {
                snapshot = new Snapshot(metrics, clock.getAsLong());
            }
        }
    }

    private boolean isCancelled(long scanGeneration) {
        return terminated || scanGeneration != generation;
    }

    private Map<String, List<DataPoint>> collectDatabaseMetrics(long scanGeneration) {
        Map<String, List<DataPoint>> metrics = new HashMap<>();
        for (var databaseName : databaseNames.get()) {
            try {
                collectDatabase(metrics, databaseName, scanGeneration);
            } catch (ScanCancelledException e) {
                throw e;
            } catch (Exception e) {
                Logger.getFleetManagerLogger()
                        .debug("Failed to collect store sizes for database %s: %s", databaseName, e.getMessage());
            }
        }
        return metrics;
    }

    private void collectDatabase(Map<String, List<DataPoint>> metrics, String databaseName, long scanGeneration) {
        var layout = DatabaseLayout.of(config, databaseName);
        var databaseDirectory = layout.databaseDirectory();
        if (!fs.isDirectory(databaseDirectory)) {
            return;
        }
        var tags = Map.of("database", databaseName);

        add(metrics, MetricNames.DISK_DATA_USED, tags, directorySize(databaseDirectory, scanGeneration));
        add(
                metrics,
                MetricNames.DISK_TRANSACTIONS_USED,
                tags,
                directorySize(layout.getTransactionLogsDirectory(), scanGeneration));
    }

    private long directorySize(Path directory, long scanGeneration) {
        if (!fs.isDirectory(directory)) {
            return -1;
        }
        try {
            return sizeOf(directory, scanGeneration);
        } catch (IOException e) {
            Logger.getFleetManagerLogger().debug("Failed to read directory size of %s: %s", directory, e.getMessage());
            return -1;
        }
    }

    private long sizeOf(Path directory, long scanGeneration) throws IOException {
        long size = 0;
        for (var file : fs.listFiles(directory)) {
            checkNotCancelled(scanGeneration);
            size += fs.isDirectory(file) ? sizeOf(file, scanGeneration) : fs.getFileSize(file);
        }
        return size;
    }

    private void checkNotCancelled(long scanGeneration) {
        if (isCancelled(scanGeneration) || Thread.currentThread().isInterrupted()) {
            throw new ScanCancelledException();
        }
    }

    private static void add(
            Map<String, List<DataPoint>> metrics, MetricNames metric, Map<String, String> tags, long value) {
        if (value < 0) {
            return;
        }
        metrics.computeIfAbsent(metric.metricName, k -> new ArrayList<>()).add(new DataPoint(tags, (double) value));
    }

    private static Map<String, List<DataPoint>> immutable(Map<String, List<DataPoint>> metrics) {
        Map<String, List<DataPoint>> copy = new HashMap<>();
        metrics.forEach((name, points) -> copy.put(name, List.copyOf(points)));
        return Map.copyOf(copy);
    }

    private record Snapshot(Map<String, List<DataPoint>> metrics, long computedAt) {}

    private static final class ScanCancelledException extends RuntimeException {
        ScanCancelledException() {
            super(null, null, false, false);
        }
    }
}
