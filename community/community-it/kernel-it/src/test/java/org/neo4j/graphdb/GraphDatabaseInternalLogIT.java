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
package org.neo4j.graphdb;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.logging.log4j.LogConfig.DEBUG_JSON_LOG;
import static org.neo4j.logging.log4j.LogConfig.DEBUG_LOG;
import static org.neo4j.logging.log4j.LogConfig.SERVER_LOGS_XML;
import static org.neo4j.test.assertion.Assert.assertEventually;

import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.stream.Stream;
import org.apache.logging.log4j.status.StatusData;
import org.apache.logging.log4j.status.StatusLogger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.Neo4jInternalErrorLogMessage;
import org.neo4j.logging.internal.LogService;
import org.neo4j.logging.log4j.Neo4jLogMarkers;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.SuppressOutput;
import org.neo4j.test.extension.SuppressOutputExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

@TestDirectoryExtension
@ResourceLock(Resources.SYSTEM_OUT)
@ExtendWith(SuppressOutputExtension.class)
class GraphDatabaseInternalLogIT {
    @Inject
    private TestDirectory testDir;

    @Inject
    private SuppressOutput suppressOutput;

    private DatabaseManagementService managementService;

    @AfterEach
    void tearDown() {
        if (managementService != null) {
            managementService.shutdown();
        }
    }

    @Test
    void shouldWriteToInternalDiagnosticsLog() throws Exception {
        // Given
        managementService = new TestDatabaseManagementServiceBuilder(testDir.homePath())
                .setConfig(
                        GraphDatabaseSettings.logs_directory,
                        testDir.directory("logs").toAbsolutePath())
                .build();

        var databaseId = ((GraphDatabaseAPI) managementService.database(DEFAULT_DATABASE_NAME)).databaseId();
        managementService.shutdown();
        Path internalLog = testDir.directory("logs").resolve(DEBUG_LOG);

        // Then
        assertThat(Files.isRegularFile(internalLog)).isEqualTo(true);
        assertThat(Files.size(internalLog)).isGreaterThan(0L);

        assertEquals(1, countOccurrences(internalLog, databaseId + " is ready."));
        assertEquals(2, countOccurrences(internalLog, databaseId + " is unavailable."));
    }

    @Test
    void shouldNotWriteDebugToInternalDiagnosticsLogByDefault() throws Exception {
        // Given
        managementService = new TestDatabaseManagementServiceBuilder(testDir.homePath())
                .setConfig(
                        GraphDatabaseSettings.logs_directory,
                        testDir.directory("logs").toAbsolutePath())
                .build();
        GraphDatabaseService db = managementService.database(DEFAULT_DATABASE_NAME);

        // When
        LogService logService = ((GraphDatabaseAPI) db).getDependencyResolver().resolveDependency(LogService.class);
        logService.getInternalLog(getClass()).debug("A debug entry");

        managementService.shutdown();
        Path internalLog = testDir.directory("logs").resolve(DEBUG_LOG);

        // Then
        assertThat(Files.isRegularFile(internalLog)).isEqualTo(true);
        assertThat(Files.size(internalLog)).isGreaterThan(0L);

        assertEquals(0, countOccurrences(internalLog, "A debug entry"));
    }

    @Test
    void shouldUseXmlConfigurationIfPresent() throws IOException {
        // Given
        Path log4jXmlConfig = testDir.homePath().resolve(SERVER_LOGS_XML);
        writeResourceToFile("testConfig.xml", log4jXmlConfig);
        managementService = new TestDatabaseManagementServiceBuilder(testDir.homePath())
                .setConfig(GraphDatabaseSettings.server_logging_config_path, log4jXmlConfig)
                .build();
        GraphDatabaseService db = managementService.database(DEFAULT_DATABASE_NAME);

        // When
        LogService logService = ((GraphDatabaseAPI) db).getDependencyResolver().resolveDependency(LogService.class);
        logService.getInternalLog(getClass()).info("An info entry");

        managementService.shutdown();
        Path internalLog = testDir.directory("logs").resolve("debug.log");
        Path internalLog2 = testDir.directory("logs").resolve("debug2.log");

        // Then
        assertThat(internalLog).isRegularFile();
        assertThat(Files.size(internalLog)).isGreaterThan(0L);
        assertThat(internalLog2).isRegularFile();
        assertThat(Files.size(internalLog2)).isGreaterThan(0L);

        assertEquals(1, countOccurrences(internalLog, "An info entry"));
        String loggingConfigInfo = "Logging config in use: File '%s'".formatted(log4jXmlConfig.toAbsolutePath());
        assertEquals(1, countOccurrences(internalLog, loggingConfigInfo));
        assertEquals(1, countOccurrencesJson(internalLog2, "message", "An info entry"));
    }

    @Test
    @Timeout(value = 3, unit = MINUTES)
    void shouldHandleReconfiguringOfXmlConfiguration() throws IOException, InterruptedException {
        // Given
        Path log4jXmlConfig = testDir.homePath().resolve(SERVER_LOGS_XML);
        Files.createDirectories(log4jXmlConfig.getParent());
        writeResourceToFile("testConfig2.xml", log4jXmlConfig);
        managementService = new TestDatabaseManagementServiceBuilder(testDir.homePath())
                .setConfig(GraphDatabaseSettings.server_logging_config_path, log4jXmlConfig)
                .build();
        GraphDatabaseService db = managementService.database(DEFAULT_DATABASE_NAME);

        InternalLog log = ((GraphDatabaseAPI) db)
                .getDependencyResolver()
                .resolveDependency(LogService.class)
                .getInternalLog(getClass());
        log.info("First info entry");

        Path internalLog = testDir.directory("logs").resolve("debug.log");
        Path internalLog2 = testDir.directory("logs").resolve("debug2.log");
        assertThat(internalLog).isRegularFile();
        assertEquals(1, countOccurrences(internalLog, "First info entry"));
        assertThat(internalLog2).doesNotExist();

        // Overwrite
        writeResourceToFile("testConfig.xml", log4jXmlConfig);

        // Wait for log4j to pick up on the changes
        do {
            log.info("another info entry");
            Thread.sleep(100);
        } while (!(Files.exists(internalLog2) && Files.size(internalLog2) > 0));

        log.info("An info entry");
        managementService.shutdown();

        assertThat(internalLog).isRegularFile();
        assertThat(internalLog2).isRegularFile();
        assertEventuallyContains(() -> countOccurrences(internalLog, "An info entry"));
        assertEventuallyContains(() -> countOccurrencesJson(internalLog2, "message", "An info entry"));
    }

    @Test
    @Timeout(value = 3, unit = MINUTES)
    void shouldHandlePathsWithSpecialCharacters() throws IOException, InterruptedException {
        // Given
        Path log4jXmlConfig = testDir.homePath().resolve(SERVER_LOGS_XML);
        Path logsDirectory = testDir.directory("%s test");
        Path internalLog = logsDirectory.resolve("debug.log");
        Path rollingLogFile = logsDirectory.resolve("debug.log.01");

        Files.createDirectories(log4jXmlConfig.getParent());
        writeResourceToFile("testConfigSpecialChars.xml", log4jXmlConfig);
        managementService = new TestDatabaseManagementServiceBuilder(testDir.homePath())
                .setConfig(GraphDatabaseSettings.server_logging_config_path, log4jXmlConfig)
                .setConfig(GraphDatabaseSettings.logs_directory, logsDirectory)
                .build();
        GraphDatabaseService db = managementService.database(DEFAULT_DATABASE_NAME);

        InternalLog log = ((GraphDatabaseAPI) db)
                .getDependencyResolver()
                .resolveDependency(LogService.class)
                .getInternalLog(getClass());
        log.info("An info entry");

        assertThat(internalLog).isRegularFile();

        // Wait for rotation
        do {
            log.info("An info entry");
            Thread.sleep(100);
        } while (!Files.exists(rollingLogFile));

        managementService.shutdown();

        assertThat(rollingLogFile).isRegularFile();
        assertThat(suppressOutput.getOutputVoice().isEmpty()).isTrue();
        assertThat(suppressOutput.getErrorVoice().isEmpty()).isTrue();
    }

    @Test
    void shouldHandleDebugLogRotationTriggeredDirectlyAtStartUp() throws IOException {
        Path log4jXmlConfig = testDir.homePath().resolve(SERVER_LOGS_XML);
        Files.createDirectories(log4jXmlConfig.getParent());
        writeResourceToFile("testConfigSmallRotation.xml", log4jXmlConfig);

        // Create debug log slightly larger than the log file rotation size to force rotation during
        // setup of the log service (before the diagnostics manager is up).
        Path logs = testDir.homePath().resolve("logs/debug.log");
        testDir.getFileSystem().mkdir(logs.getParent());
        try (var file = new RandomAccessFile(logs.toFile(), "rw")) {
            file.setLength(210);
        }
        assertThat(testDir.getFileSystem().getFileSize(logs)).isGreaterThan(200);

        managementService = new TestDatabaseManagementServiceBuilder(testDir.homePath())
                .setConfig(GraphDatabaseSettings.server_logging_config_path, log4jXmlConfig)
                .build();

        // Should not have gotten errors because of the diagnostics manager not being setup at
        // the time of writing the header for the rotated log
        List<StatusData> statusData = StatusLogger.getLogger().getStatusData();
        for (StatusData statusDatum : statusData) {
            assertThat(statusDatum.getFormattedStatus()).doesNotContain("ERROR");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldIncludeInternalErrorMarkerWhenSettingEnabled(boolean enabled) throws Exception {
        // Given
        managementService = new TestDatabaseManagementServiceBuilder(testDir.homePath())
                .setConfig(Map.of(
                        GraphDatabaseSettings.logs_directory,
                        testDir.directory("logs").toAbsolutePath(),
                        GraphDatabaseInternalSettings.log_markers_enabled,
                        enabled))
                .build();
        GraphDatabaseService db = managementService.database(DEFAULT_DATABASE_NAME);
        InternalLog log = ((GraphDatabaseAPI) db)
                .getDependencyResolver()
                .resolveDependency(LogService.class)
                .getInternalLog(getClass());
        log.info(new Neo4jInternalErrorLogMessage(
                Neo4jLogMarkers.KERNEL,
                "KABOOM!!!! SOMETHING WENT HORRIBLY WRONG!!!",
                new RuntimeException("ComicRaysFlippedMyBitException")));

        managementService.shutdown();
        Path internalJsonLog = testDir.directory("logs").resolve(DEBUG_JSON_LOG);

        // Then
        assertThat(Files.isRegularFile(internalJsonLog)).isEqualTo(true);
        assertThat(Files.size(internalJsonLog)).isGreaterThan(0L);

        assertEquals(
                enabled ? 1 : 0,
                countOccurrences(internalJsonLog, "\"marker\":{\"parents\":[\"INTERNAL_ERROR\"],\"name\":\"KERNEL\"}"));
    }

    private static void assertEventuallyContains(Callable<Long> instances) {
        assertEventually(instances, l -> l > 0, 1, MINUTES);
    }

    private static long countOccurrences(Path file, String substring) throws IOException {
        try (Stream<String> lines = Files.lines(file)) {
            return lines.filter(line -> line.contains(substring)).count();
        }
    }

    private void writeResourceToFile(String name, Path log4jXmlConfig) throws IOException {
        try (InputStream in = getClass().getResourceAsStream(name)) {
            Files.copy(requireNonNull(in), log4jXmlConfig, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static long countOccurrencesJson(Path file, String key, String substring) throws IOException {
        ObjectMapper mapper = JsonMapper.shared();
        try (Stream<String> lines = Files.lines(file)) {
            return lines.filter(line -> {
                        JsonNode logLine = mapper.readTree(line);
                        String value = logLine.get(key).asString();
                        return value.contains(substring);
                    })
                    .count();
        }
    }
}
