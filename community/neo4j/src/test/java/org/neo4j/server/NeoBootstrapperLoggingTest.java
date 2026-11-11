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
package org.neo4j.server;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.graphdb.config.Configuration;
import org.neo4j.graphdb.facade.GraphDatabaseDependencies;
import org.neo4j.logging.FormattedLogFormat;
import org.neo4j.logging.log4j.Log4jLogProvider;
import org.neo4j.logging.log4j.SystemLogger;

@ResourceLock(Resources.SYSTEM_OUT)
class NeoBootstrapperLoggingTest {

    private TestBootstrapper bootstrapper;

    @AfterEach
    void tearDown() {
        if (bootstrapper != null) {
            bootstrapper.stop();
        }
        // The logging setup failure path returns without removing the error listener that start() installs.
        SystemLogger.errorsEncounteredDuringSetup();
    }

    @Test
    void fallbackLogProviderWritesJsonWhenTheConsoleFormatIsJson() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        try (Log4jLogProvider provider = NeoBootstrapper.createFallbackLogProvider(FormattedLogFormat.JSON, out)) {
            provider.getLog(NeoBootstrapperLoggingTest.class).error("failed to start", new RuntimeException("boom"));
        }

        String output = out.toString(UTF_8);
        assertThat(output.lines().toList()).hasSize(1);
        assertThat(output).contains("\"level\":\"ERROR\"");
        assertThat(output).contains("\"message\":\"failed to start\"");
        assertThat(output).contains("\"stacktrace\":\"java.lang.RuntimeException: boom");
        assertThat(output).contains("\\n\\tat ");
    }

    @Test
    void fallbackLogProviderWritesPlainTextWhenTheConsoleFormatIsPlain() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        try (Log4jLogProvider provider = NeoBootstrapper.createFallbackLogProvider(FormattedLogFormat.PLAIN, out)) {
            provider.getLog(NeoBootstrapperLoggingTest.class).error("failed to start", new RuntimeException("boom"));
        }

        String output = out.toString(UTF_8);
        assertThat(output).contains(" ERROR ");
        assertThat(output).contains("failed to start");
        assertThat(output).doesNotContain("\"message\"");
        assertThat(output.lines().count()).isGreaterThan(1);
    }

    @Test
    void reportsALoggingSetupFailureAsJsonWhenTheConsoleFormatIsJson(@TempDir Path home) {
        Config config = configWithMissingUserLogs(home)
                .set(GraphDatabaseInternalSettings.log_console_format, FormattedLogFormat.JSON)
                .build();
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        int exitCode = startCapturingStdOut(config, home, out);

        assertThat(exitCode).isEqualTo(NeoBootstrapper.INVALID_CONFIGURATION_ERROR_CODE);
        String output = out.toString(UTF_8);
        assertThat(output.lines().toList()).hasSize(1);
        assertThat(output).contains("\"level\":\"ERROR\"");
        assertThat(output).contains("Failed to configure logging");
        assertThat(output).contains("\"stacktrace\":");
    }

    @Test
    void reportsALoggingSetupFailureAsPlainTextByDefault(@TempDir Path home) {
        Config config = configWithMissingUserLogs(home).build();
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        int exitCode = startCapturingStdOut(config, home, out);

        assertThat(exitCode).isEqualTo(NeoBootstrapper.INVALID_CONFIGURATION_ERROR_CODE);
        String output = out.toString(UTF_8);
        assertThat(output).contains(" ERROR ");
        assertThat(output).contains("Failed to configure logging");
        assertThat(output).doesNotContain("\"message\"");
    }

    @Test
    void reportsLog4jSetupErrorsAsJsonWhenTheConsoleFormatIsJson(@TempDir Path home) throws IOException {
        Path confDir = Files.createDirectories(home.resolve("conf"));
        Path userLogs = confDir.resolve("user-logs.xml");
        Files.writeString(userLogs, """
                <Configuration><Appenders><Console name="ConsoleAppender" target="SYSTEM_OUT"><NoSuchLayout/></Console></Appenders><Loggers><Root level="INFO"><AppenderRef ref="ConsoleAppender"/></Root></Loggers></Configuration>
                """);
        Config config = Config.newBuilder()
                .set(GraphDatabaseSettings.neo4j_home, home)
                .set(GraphDatabaseSettings.user_logging_config_path, userLogs)
                .set(GraphDatabaseInternalSettings.log_console_format, FormattedLogFormat.JSON)
                .build();
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        int exitCode = startCapturingStdOut(config, home, out);

        assertThat(exitCode).isEqualTo(NeoBootstrapper.INVALID_CONFIGURATION_ERROR_CODE);
        String output = out.toString(UTF_8).strip();
        assertThat(output).isNotEmpty();
        assertThat(output.lines()).anyMatch(line -> line.startsWith("{\"") && line.endsWith("}"));
        assertThat(output).contains("Console contains an invalid element or attribute");
    }

    private static Config.Builder configWithMissingUserLogs(Path home) {
        return Config.newBuilder()
                .set(GraphDatabaseSettings.neo4j_home, home)
                .set(
                        GraphDatabaseSettings.user_logging_config_path,
                        home.resolve("conf").resolve("missing-user-logs.xml"));
    }

    private int startCapturingStdOut(Config config, Path home, ByteArrayOutputStream out) {
        PrintStream originalOut = System.out;
        try {
            System.setOut(new PrintStream(out, true, UTF_8));
            bootstrapper = new TestBootstrapper();
            return bootstrapper.start(home, config, false);
        } finally {
            System.setOut(originalOut);
        }
    }

    private static class TestBootstrapper extends NeoBootstrapper {
        @Override
        protected DatabaseManagementService createNeo(
                Config config, boolean daemonMode, GraphDatabaseDependencies dependencies) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected boolean checkLicenseAgreement(Path homeDir, Configuration config, boolean daemonMode) {
            return true;
        }

        @Override
        protected void logOnLicenseEvaluation(Path homeDir, Configuration config, Instant databaseCreationDate) {}
    }
}
