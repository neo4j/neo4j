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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.fleetmanagement.communication.model.DataPoint;

class DiskUsageCollectorTest {
    @TempDir
    Path home;

    @Test
    void collectsCapacityForAllDirectories() throws Exception {
        var config = config();
        Files.createDirectories(home.resolve("metrics"));
        var collector = new DiskUsageCollector(config, path -> fileStore());

        Map<String, List<DataPoint>> data = new HashMap<>();
        collector.collect(data);

        assertThat(data.get(DiskUsageCollector.MetricNames.DISK_TOTAL.metricName))
                .containsExactlyInAnyOrder(
                        point("home", 100),
                        point("data", 100),
                        point("transactions", 100),
                        point("logs", 100),
                        point("metrics", 100));
        assertThat(data.get(DiskUsageCollector.MetricNames.DISK_USED.metricName))
                .containsExactlyInAnyOrder(
                        point("home", 60),
                        point("data", 60),
                        point("transactions", 60),
                        point("logs", 60),
                        point("metrics", 60));
        assertThat(data.get(DiskUsageCollector.MetricNames.DISK_FREE.metricName))
                .containsExactlyInAnyOrder(
                        point("home", 30),
                        point("data", 30),
                        point("transactions", 30),
                        point("logs", 30),
                        point("metrics", 30));
    }

    @Test
    void skipsMissingDirectories() throws Exception {
        var collector = new DiskUsageCollector(config(), path -> fileStore());

        Map<String, List<DataPoint>> data = new HashMap<>();
        collector.collect(data);

        assertThat(data.get(DiskUsageCollector.MetricNames.DISK_TOTAL.metricName))
                .containsExactlyInAnyOrder(
                        point("home", 100), point("data", 100), point("transactions", 100), point("logs", 100));
    }

    @Test
    void fallsBackToUsableSpaceWhenUnallocatedSpaceIsUnavailable() throws Exception {
        var collector = new DiskUsageCollector(config(), path -> fileStoreWithoutUnallocatedSpace());

        Map<String, List<DataPoint>> data = new HashMap<>();
        collector.collect(data);

        assertThat(data.get(DiskUsageCollector.MetricNames.DISK_USED.metricName))
                .containsExactlyInAnyOrder(
                        point("home", 70), point("data", 70), point("transactions", 70), point("logs", 70));
        assertThat(data.get(DiskUsageCollector.MetricNames.DISK_FREE.metricName))
                .containsExactlyInAnyOrder(
                        point("home", 30), point("data", 30), point("transactions", 30), point("logs", 30));
    }

    private Config config() throws IOException {
        var data = Files.createDirectories(home.resolve("data"));
        var transactions = Files.createDirectories(home.resolve("transactions"));
        var logs = Files.createDirectories(home.resolve("logs"));
        return Config.newBuilder()
                .set(GraphDatabaseSettings.neo4j_home, home)
                .set(GraphDatabaseSettings.data_directory, data)
                .set(GraphDatabaseSettings.transaction_logs_root_path, transactions)
                .set(GraphDatabaseSettings.logs_directory, logs)
                .build();
    }

    private static FileStore fileStore() {
        var fileStore = mock(FileStore.class);
        try {
            when(fileStore.getTotalSpace()).thenReturn(100L);
            when(fileStore.getUsableSpace()).thenReturn(30L);
            when(fileStore.getUnallocatedSpace()).thenReturn(40L);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return fileStore;
    }

    private static FileStore fileStoreWithoutUnallocatedSpace() {
        var fileStore = mock(FileStore.class);
        try {
            when(fileStore.getTotalSpace()).thenReturn(100L);
            when(fileStore.getUsableSpace()).thenReturn(30L);
            when(fileStore.getUnallocatedSpace()).thenThrow(new IOException("unallocated space not supported"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return fileStore;
    }

    private static DataPoint point(String path, double value) {
        return new DataPoint(Map.of("path", path), value);
    }
}
