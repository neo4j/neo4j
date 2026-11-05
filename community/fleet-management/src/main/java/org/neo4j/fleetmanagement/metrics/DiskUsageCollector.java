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
import java.io.UncheckedIOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.fleetmanagement.communication.model.DataPoint;
import org.neo4j.fleetmanagement.utils.Logger;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.io.layout.Neo4jLayout;

public class DiskUsageCollector implements ICollector {
    public enum MetricNames {
        DISK_TOTAL("fleet_management_disk_total"),
        DISK_USED("fleet_management_disk_used"),
        DISK_FREE("fleet_management_disk_free");

        public final String metricName;

        MetricNames(String metricName) {
            this.metricName = metricName;
        }
    }

    private static final String METRICS_DIRECTORY_SETTING = "server.directories.metrics";

    private final Map<String, Path> directories;
    private final Function<Path, FileStore> fileStoreResolver;

    public DiskUsageCollector(Config config) {
        this(config, DiskUsageCollector::fileStoreOf);
    }

    DiskUsageCollector(Config config, Function<Path, FileStore> fileStoreResolver) {
        this.directories = resolveDirectories(config);
        this.fileStoreResolver = fileStoreResolver;
    }

    private static Map<String, Path> resolveDirectories(Config config) {
        var layout = Neo4jLayout.of(config);
        var directories = new LinkedHashMap<String, Path>();
        directories.put("home", layout.homeDirectory());
        directories.put("data", layout.dataDirectory());
        directories.put("transactions", layout.transactionLogsRootDirectory());
        directories.put("logs", config.get(GraphDatabaseSettings.logs_directory));
        directories.put("metrics", metricsDirectory(config, layout));
        return directories;
    }

    private static Path metricsDirectory(Config config, Neo4jLayout layout) {
        Map<String, Setting<Object>> declaredSettings = config.getDeclaredSettings();
        var setting = declaredSettings.get(METRICS_DIRECTORY_SETTING);
        if (setting != null) {
            return Path.of(config.get(setting).toString());
        }
        return layout.homeDirectory().resolve("metrics");
    }

    private static FileStore fileStoreOf(Path path) {
        try {
            return Files.getFileStore(path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static long usedSpace(FileStore fileStore, long total, long free) {
        try {
            return total - fileStore.getUnallocatedSpace();
        } catch (IOException e) {
            // Not every filesystem provider exposes unallocated space; fall back to the usable-space based estimate
            return total - free;
        }
    }

    @Override
    public void start() {}

    @Override
    public void collect(Map<String, List<DataPoint>> data) {
        directories.forEach((name, path) -> {
            if (!Files.exists(path)) {
                return;
            }
            try {
                var fileStore = fileStoreResolver.apply(path);
                var total = fileStore.getTotalSpace();
                var free = fileStore.getUsableSpace();
                var used = usedSpace(fileStore, total, free);
                var tags = Map.of("path", name);
                add(data, MetricNames.DISK_TOTAL, tags, total);
                add(data, MetricNames.DISK_USED, tags, used);
                add(data, MetricNames.DISK_FREE, tags, free);
            } catch (Exception e) {
                Logger.getFleetManagerLogger()
                        .debug("Failed to read disk usage for %s directory %s: %s", name, path, e.getMessage());
            }
        });
    }

    private static void add(
            Map<String, List<DataPoint>> data, MetricNames metric, Map<String, String> tags, long value) {
        data.computeIfAbsent(metric.metricName, k -> new ArrayList<>()).add(new DataPoint(tags, (double) value));
    }
}
