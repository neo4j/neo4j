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
package org.neo4j.fleetmanagement.configuration;

import static org.assertj.core.api.Assertions.assertThat;

import java.beans.PropertyChangeEvent;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.neo4j.fleetmanagement.actions.FleetAction;
import org.neo4j.fleetmanagement.communication.model.ConfigurationResponse;
import org.neo4j.fleetmanagement.communication.model.MetricsDefinitionResponse;
import org.neo4j.fleetmanagement.metrics.model.MetricsDefinition;

class ConfigurationTest {

    @Test
    void updateConfigurationIfPresentFiresPendingActionsChange() {
        var configuration = new Configuration();
        var events = new ArrayList<PropertyChangeEvent>();
        configuration.addPropertyChangeListener(events::add);
        var actions = List.of(new FleetAction(
                "a1", FleetAction.Type.GENERATE_AND_UPLOAD_DIAGNOSTICS_REPORT, FleetAction.Category.SERVER, null));
        var response = new ConfigurationResponse();
        response.setPendingActions(actions);

        Configuration.updateConfigurationIfPresent(configuration, response);

        assertThat(events).singleElement().satisfies(event -> {
            assertThat(event.getPropertyName()).isEqualTo(Configuration.PENDING_ACTIONS_CHANGE);
            assertThat(event.getNewValue()).isEqualTo(actions);
        });
    }

    @Test
    void updateConfigurationIfPresentWithoutPendingActionsFiresNothing() {
        var configuration = new Configuration();
        var events = new ArrayList<PropertyChangeEvent>();
        configuration.addPropertyChangeListener(events::add);

        Configuration.updateConfigurationIfPresent(configuration, new ConfigurationResponse());
        Configuration.updateConfigurationIfPresent(configuration, null);

        assertThat(events).isEmpty();
    }

    @Test
    void updateConfigurationIfPresentSkipsUnknownMetricTypes() {
        var configuration = new Configuration();
        var response = new ConfigurationResponse();
        response.setMetrics(List.of(metricResponse("known", "GAUGE"), metricResponse("future", "FUTURE_TYPE")));

        Configuration.updateConfigurationIfPresent(configuration, response);

        assertThat(configuration.getMetrics()).singleElement().satisfies(metric -> {
            assertThat(metric.getName()).isEqualTo("known");
            assertThat(metric.getJmxMetricSpecification().metricType)
                    .isEqualTo(MetricsDefinition.JmxMetricSpecification.MetricTypeEnum.GAUGE);
        });
    }

    @Test
    void updateConfigurationIfPresentKeepsMetricsWhenAllTypesAreUnknown() {
        var configuration = new Configuration();
        var previous = List.of(MetricsDefinition.from(metricResponse("previous", "GAUGE")));
        configuration.setMetrics(previous);
        var response = new ConfigurationResponse();
        response.setMetrics(List.of(metricResponse("future", "FUTURE_TYPE")));

        Configuration.updateConfigurationIfPresent(configuration, response);

        assertThat(configuration.getMetrics()).isEqualTo(previous);
    }

    @Test
    void updateConfigurationIfPresentIgnoresUnknownReportingIntervals() {
        var configuration = new Configuration();
        var response = new ConfigurationResponse();
        response.setReportingIntervals(Map.of("ping", "PT60S", "future_task", "PT10S", "another_future_task", "PT20S"));

        Configuration.updateConfigurationIfPresent(configuration, response);

        assertThat(configuration.getTaskReportingInterval())
                .containsExactly(Map.entry(Configuration.TaskType.PING, 60L));
    }

    @Test
    void updateConfigurationIfPresentKeepsReportingIntervalsWhenAllTasksAreUnknown() {
        var configuration = new Configuration();
        configuration.setTaskReportingInterval(Map.of(Configuration.TaskType.PING, 30L));
        var response = new ConfigurationResponse();
        response.setReportingIntervals(Map.of("future_task", "PT10S"));

        Configuration.updateConfigurationIfPresent(configuration, response);

        assertThat(configuration.getTaskReportingInterval())
                .containsExactly(Map.entry(Configuration.TaskType.PING, 30L));
    }

    @Test
    void updateConfigurationIfPresentToleratesDuplicateReportingIntervals() {
        var configuration = new Configuration();
        var intervals = new LinkedHashMap<String, String>();
        intervals.put("ping", "PT60S");
        intervals.put("PING", "PT90S");
        var response = new ConfigurationResponse();
        response.setReportingIntervals(intervals);

        Configuration.updateConfigurationIfPresent(configuration, response);

        assertThat(configuration.getTaskReportingInterval())
                .containsExactly(Map.entry(Configuration.TaskType.PING, 90L));
    }

    private static MetricsDefinitionResponse metricResponse(String name, String metricType) {
        var response = new MetricsDefinitionResponse();
        response.name = name;
        response.metricName = "jmx." + name;
        response.tags = List.of();
        response.metricType = metricType;
        return response;
    }

    @Test
    void taskTypeFromString() {
        assertThat(Configuration.TaskType.fromString("diagnostic_report"))
                .isEqualTo(Configuration.TaskType.DIAGNOSTIC_REPORT);
        assertThat(Configuration.TaskType.fromString("DIAGNOSTIC_REPORT"))
                .isEqualTo(Configuration.TaskType.DIAGNOSTIC_REPORT);
        assertThat(Configuration.TaskType.fromString("not-a-task")).isEqualTo(Configuration.TaskType.UNKNOWN);
    }
}
