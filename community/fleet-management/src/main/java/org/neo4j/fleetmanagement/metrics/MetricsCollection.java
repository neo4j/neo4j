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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.neo4j.common.Edition;
import org.neo4j.configuration.Config;
import org.neo4j.dbms.database.DatabaseContextProvider;
import org.neo4j.fleetmanagement.communication.model.DataPoint;
import org.neo4j.fleetmanagement.configuration.Configuration;
import org.neo4j.fleetmanagement.utils.Logger;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.kernel.database.NamedDatabaseId;
import org.neo4j.kernel.impl.factory.DbmsInfo;
import org.neo4j.scheduler.JobScheduler;

public class MetricsCollection {
    private final List<ICollector> collectors;

    public MetricsCollection(
            Config config,
            Configuration configuration,
            DbmsInfo dbmsInfo,
            DatabaseContextProvider<?> databaseContextProvider,
            FileSystemAbstraction fs,
            JobScheduler jobScheduler) {
        this(createCollectors(config, configuration, dbmsInfo, databaseContextProvider, fs, jobScheduler));
    }

    MetricsCollection(List<ICollector> collectors) {
        this.collectors = collectors;
    }

    private static List<ICollector> createCollectors(
            Config config,
            Configuration configuration,
            DbmsInfo dbmsInfo,
            DatabaseContextProvider<?> databaseContextProvider,
            FileSystemAbstraction fs,
            JobScheduler jobScheduler) {
        var collectors = new ArrayList<ICollector>(List.of(new CpuCollector(), new MemoryCollector()));
        if (Edition.COMMUNITY.equals(dbmsInfo.edition)) {
            collectors.add(new CommunityEditionNeo4jMetricsCollector(config));
        } else {
            // Disk and per-database store sizes are Enterprise-only, matching what the legacy NOM agent collected
            collectors.add(new DiskUsageCollector(config));
            collectors.add(new DatabaseStoreSizeCollector(
                    config, fs, () -> databaseNames(databaseContextProvider), jobScheduler));
            collectors.add(new Neo4jMetricsCollector(config, configuration));
        }
        return collectors;
    }

    private static Collection<String> databaseNames(DatabaseContextProvider<?> databaseContextProvider) {
        return databaseContextProvider.registeredDatabases().keySet().stream()
                .map(NamedDatabaseId::name)
                .toList();
    }

    public void start() {
        for (ICollector collector : collectors) {
            collector.start();
        }
    }

    public void stop() {
        for (ICollector collector : collectors) {
            try {
                collector.stop();
            } catch (Exception e) {
                Logger.getNeo4jLogger()
                        .warn(
                                "Fleet manager failed to stop %s metrics collector",
                                collector.getClass().getSimpleName(), e);
            }
        }
    }

    public void startReporting() {
        for (ICollector collector : collectors) {
            try {
                collector.startReporting();
            } catch (Exception e) {
                Logger.getNeo4jLogger()
                        .warn(
                                "Fleet manager failed to start reporting of %s metrics collector",
                                collector.getClass().getSimpleName(), e);
            }
        }
    }

    public void stopReporting() {
        for (ICollector collector : collectors) {
            try {
                collector.stopReporting();
            } catch (Exception e) {
                Logger.getNeo4jLogger()
                        .warn(
                                "Fleet manager failed to stop reporting of %s metrics collector",
                                collector.getClass().getSimpleName(), e);
            }
        }
    }

    public Map<String, List<DataPoint>> collect() {
        Map<String, List<DataPoint>> metricsData = new HashMap<>();
        for (ICollector collector : collectors) {
            try {
                collector.collect(metricsData);
            } catch (Exception e) {
                Logger.getNeo4jLogger()
                        .warn(
                                "Fleet manager failed to collect %s metrics",
                                collector.getClass().getSimpleName(), e);
            }
        }

        return metricsData;
    }
}
