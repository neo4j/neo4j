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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.dbms.database.DatabaseContextProvider;
import org.neo4j.fleetmanagement.communication.model.DataPoint;
import org.neo4j.fleetmanagement.configuration.Configuration;
import org.neo4j.fleetmanagement.utils.Logger;
import org.neo4j.io.fs.DefaultFileSystemAbstraction;
import org.neo4j.kernel.impl.factory.DbmsInfo;
import org.neo4j.logging.Log;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobMonitoringParams;
import org.neo4j.scheduler.JobScheduler;

class MetricsCollectionTest {
    @BeforeAll
    static void beforeAll() {
        Logger.initLogger(mock(Log.class));
    }

    @Test
    void keepsCollectingWhenACollectorFails() {
        var failing = new ICollector() {
            @Override
            public void collect(Map<String, List<DataPoint>> data) {
                throw new RuntimeException("collection failed");
            }

            @Override
            public void start() {}
        };
        var working = new ICollector() {
            @Override
            public void collect(Map<String, List<DataPoint>> data) {
                data.put("metric", List.of(new DataPoint(1.0)));
            }

            @Override
            public void start() {}
        };
        var collection = new MetricsCollection(List.of(failing, working));

        assertThat(collection.collect()).containsEntry("metric", List.of(new DataPoint(1.0)));
    }

    @Test
    void stopsAllCollectors() {
        var collector = mock(ICollector.class);

        new MetricsCollection(List.of(collector)).stop();

        verify(collector).stop();
    }

    @Test
    void startsAndStopsReportingOnAllCollectors() {
        var collector = mock(ICollector.class);

        var collection = new MetricsCollection(List.of(collector));
        collection.startReporting();
        collection.stopReporting();

        verify(collector).startReporting();
        verify(collector).stopReporting();
    }

    @Test
    void communityEditionDoesNotUseTheFilesystemCollectors() {
        var jobScheduler = mock(JobScheduler.class);
        var collection = new MetricsCollection(
                Config.defaults(),
                new Configuration(),
                DbmsInfo.COMMUNITY,
                mock(DatabaseContextProvider.class),
                new DefaultFileSystemAbstraction(),
                jobScheduler);

        collection.start();
        collection.startReporting();

        verifyNoInteractions(jobScheduler);
    }

    @Test
    void enterpriseEditionSchedulesTheStoreSizeScan() {
        var jobScheduler = mock(JobScheduler.class);
        var collection = new MetricsCollection(
                Config.defaults(),
                new Configuration(),
                DbmsInfo.ENTERPRISE,
                mock(DatabaseContextProvider.class),
                new DefaultFileSystemAbstraction(),
                jobScheduler);

        collection.startReporting();

        verify(jobScheduler)
                .scheduleRecurring(
                        eq(Group.FILE_IO_HELPER),
                        any(JobMonitoringParams.class),
                        any(Runnable.class),
                        anyLong(),
                        anyLong(),
                        eq(TimeUnit.MILLISECONDS));
    }
}
