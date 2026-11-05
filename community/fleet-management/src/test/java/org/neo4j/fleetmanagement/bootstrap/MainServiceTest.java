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
package org.neo4j.fleetmanagement.bootstrap;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.fleetmanagement.communication.ConnectService;
import org.neo4j.fleetmanagement.communication.DiagnosticsService;
import org.neo4j.fleetmanagement.communication.MetricsService;
import org.neo4j.fleetmanagement.communication.MigrationToAuraService;
import org.neo4j.fleetmanagement.communication.PingService;
import org.neo4j.fleetmanagement.communication.QueryService;
import org.neo4j.fleetmanagement.communication.SecurityLogsService;
import org.neo4j.fleetmanagement.communication.TopologyService;
import org.neo4j.fleetmanagement.configuration.ClusterSync;
import org.neo4j.fleetmanagement.configuration.Configuration;
import org.neo4j.fleetmanagement.configuration.State;
import org.neo4j.fleetmanagement.utils.Logger;
import org.neo4j.logging.Log;
import org.neo4j.monitoring.Monitors;

class MainServiceTest {
    private State state;
    private Configuration configuration;
    private MetricsService metricsService;
    private MainService mainService;

    @BeforeAll
    static void beforeAll() {
        Logger.initLogger(mock(Log.class));
    }

    @BeforeEach
    void setUp() {
        state = new State();
        configuration = new Configuration();
        metricsService = mock(MetricsService.class);
        var scheduler = mock(ScheduledExecutorService.class);
        when(scheduler.scheduleAtFixedRate(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class)))
                .thenReturn(mock(ScheduledFuture.class));
        mainService = new MainService(
                mock(TopologyService.class),
                metricsService,
                mock(QueryService.class),
                mock(MigrationToAuraService.class),
                mock(DiagnosticsService.class),
                mock(ClusterSync.class),
                scheduler,
                mock(ConnectService.class),
                mock(PingService.class),
                mock(SecurityLogsService.class),
                state,
                configuration,
                mock(Monitors.class),
                Config.defaults());
    }

    @Test
    void startsAndStopsBackgroundCollectionWithMetricsReporting() {
        configuration.setTaskReportingInterval(Map.of(Configuration.TaskType.METRICS, 60L));
        mainService.start();

        verify(metricsService).start();
        verify(metricsService, never()).startReporting();

        state.setConnected();

        verify(metricsService).startReporting();

        state.setDisconnected("connection lost");

        verify(metricsService).stopReporting();
    }

    @Test
    void doesNotStartBackgroundCollectionWithoutMetricsInterval() {
        configuration.setTaskReportingInterval(Map.of(Configuration.TaskType.PING, 60L));
        mainService.start();
        state.setConnected();

        verify(metricsService, never()).startReporting();

        state.setDisconnected("connection lost");

        verify(metricsService).stopReporting();
    }
}
