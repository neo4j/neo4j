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

import java.beans.PropertyChangeListener;
import java.beans.PropertyChangeSupport;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import org.neo4j.fleetmanagement.actions.FleetAction;
import org.neo4j.fleetmanagement.communication.model.ConfigurationResponse;
import org.neo4j.fleetmanagement.communication.model.MetricsDefinitionResponse;
import org.neo4j.fleetmanagement.communication.model.MigrationToAura;
import org.neo4j.fleetmanagement.metrics.model.MetricsDefinition;

public class Configuration {
    private final PropertyChangeSupport changeSupport;
    private List<MetricsDefinition> metrics;
    private List<String> neo4jConfigKeyGlobs;
    private Map<TaskType, Long> taskReportingInterval;
    private List<MigrationToAura> migrationsToAura;
    private List<FleetAction> pendingActions;

    public static final String METRICS_CHANGE = "metrics";
    public static final String NEO4J_CONFIGS_CHANGE = "neo4jConfigs";
    public static final String TASK_REPORTING_INTERVAL_CHANGE = "taskReportingInterval";
    public static final String MIGRATIONS_TO_AURA_CHANGE = "migrationsToAura";
    public static final String PENDING_ACTIONS_CHANGE = "pendingActions";

    public Configuration() {
        this.changeSupport = new PropertyChangeSupport(this);
    }

    public void addPropertyChangeListener(PropertyChangeListener listener) {
        changeSupport.addPropertyChangeListener(listener);
    }

    public void removePropertyChangeListeners() {
        for (var listener : changeSupport.getPropertyChangeListeners()) {
            changeSupport.removePropertyChangeListener(listener);
        }
    }

    public void setMigrationsToAura(List<MigrationToAura> migrationsToAura) {
        var oldMigrationsToAura = this.migrationsToAura;
        this.migrationsToAura = migrationsToAura;
        changeSupport.firePropertyChange(MIGRATIONS_TO_AURA_CHANGE, oldMigrationsToAura, migrationsToAura);
    }

    public void setMetrics(List<MetricsDefinition> metrics) {
        var oldMetrics = this.metrics;
        this.metrics = metrics;
        changeSupport.firePropertyChange(METRICS_CHANGE, oldMetrics, metrics);
    }

    public List<MetricsDefinition> getMetrics() {
        return metrics;
    }

    public void setTaskReportingInterval(Map<TaskType, Long> taskReportingInterval) {
        var oldTaskReportingInterval = this.taskReportingInterval;
        this.taskReportingInterval = taskReportingInterval;
        changeSupport.firePropertyChange(
                TASK_REPORTING_INTERVAL_CHANGE, oldTaskReportingInterval, taskReportingInterval);
    }

    public Map<TaskType, Long> getTaskReportingInterval() {
        return taskReportingInterval;
    }

    public void setNeo4jConfigKeyGlobs(List<String> neo4jConfigKeyGlobs) {
        var oldNeo4jConfigs = this.neo4jConfigKeyGlobs;
        this.neo4jConfigKeyGlobs = neo4jConfigKeyGlobs;
        changeSupport.firePropertyChange(NEO4J_CONFIGS_CHANGE, oldNeo4jConfigs, neo4jConfigKeyGlobs);
    }

    public List<String> getNeo4jConfigKeyGlobs() {
        return neo4jConfigKeyGlobs;
    }

    public enum TaskType {
        TOPOLOGY,
        METRICS,
        PING,
        QUERIES,
        SECURITY_LOGS,
        MIGRATIONS_TO_AURA,
        DIAGNOSTIC_REPORT,
        UNKNOWN;

        public static TaskType fromString(String type) {
            try {
                return TaskType.valueOf(type.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                return UNKNOWN;
            }
        }
    }

    public void setPendingActions(List<FleetAction> newPendingActions) {
        final var oldPendingActions = this.pendingActions;
        this.pendingActions = newPendingActions;
        changeSupport.firePropertyChange(PENDING_ACTIONS_CHANGE, oldPendingActions, newPendingActions);
    }

    public static void updateConfigurationIfPresent(
            Configuration configuration, ConfigurationResponse configurationResponse) throws IllegalArgumentException {
        if (configurationResponse == null) {
            return;
        }
        updateMetrics(configuration, configurationResponse.getMetrics());
        updateNeo4jConfigKeyGlobs(configuration, configurationResponse.getNeo4jConfigKeyGlobs());
        updateReportingIntervals(configuration, configurationResponse.getReportingIntervals());
        updateMigrationsToAura(configuration, configurationResponse.getPendingMigrationsToAura());
        updatePendingActions(configuration, configurationResponse.getPendingActions());
    }

    private static void updateMetrics(Configuration configuration, List<MetricsDefinitionResponse> metrics) {
        if (metrics == null) {
            return;
        }
        var definitions = metrics.stream()
                .map(MetricsDefinition::from)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        if (!definitions.isEmpty()) {
            configuration.setMetrics(definitions);
        }
    }

    private static void updateNeo4jConfigKeyGlobs(Configuration configuration, List<String> neo4jConfigKeyGlobs) {
        if (neo4jConfigKeyGlobs != null && !neo4jConfigKeyGlobs.isEmpty()) {
            configuration.setNeo4jConfigKeyGlobs(neo4jConfigKeyGlobs);
        }
    }

    private static void updateReportingIntervals(Configuration configuration, Map<String, String> reportingIntervals) {
        if (reportingIntervals == null) {
            return;
        }
        var intervals = new HashMap<TaskType, Long>();
        try {
            reportingIntervals.forEach((name, value) -> {
                var taskType = TaskType.fromString(name);
                if (taskType != TaskType.UNKNOWN) {
                    intervals.put(taskType, Duration.parse(value).getSeconds());
                }
            });
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Invalid duration format in reporting intervals: " + e.getMessage(), e);
        }
        if (!intervals.isEmpty()) {
            configuration.setTaskReportingInterval(intervals);
        }
    }

    private static void updateMigrationsToAura(Configuration configuration, List<MigrationToAura> migrationsToAura) {
        if (migrationsToAura != null) {
            configuration.setMigrationsToAura(migrationsToAura);
        }
    }

    private static void updatePendingActions(Configuration configuration, List<FleetAction> pendingActions) {
        if (pendingActions != null) {
            configuration.setPendingActions(pendingActions);
        }
    }
}
