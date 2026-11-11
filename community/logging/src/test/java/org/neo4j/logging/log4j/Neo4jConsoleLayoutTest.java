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
package org.neo4j.logging.log4j;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.PrintWriter;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.impl.Log4jLogEvent;
import org.apache.logging.log4j.message.SimpleMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class Neo4jConsoleLayoutTest {

    static final String DATE_PATTERN = "\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\\.\\d{3}[+-]\\d{4}";

    private final Configuration configuration = new Neo4jConfiguration();

    @Test
    void plainWritesTheTextFormat() {
        Neo4jConsoleLayout layout = Neo4jConsoleLayout.createLayout("PLAIN", configuration);

        assertThat(layout.toSerializable(event(Level.WARN, "test", null)))
                .matches(format(DATE_PATTERN + " %-5s test%n", Level.WARN));
    }

    @Test
    void plainWritesTheThrowable() {
        Neo4jConsoleLayout layout = Neo4jConsoleLayout.createLayout("PLAIN", configuration);

        assertThat(layout.toSerializable(event(Level.ERROR, "failed", newThrowable("stack"))))
                .contains("failed")
                .contains("\tat org.neo4j.logging.log4j.Neo4jConsoleLayoutTest");
    }

    @Test
    void jsonWritesOneObjectPerEvent() {
        Neo4jConsoleLayout layout = Neo4jConsoleLayout.createLayout("JSON", configuration);

        assertThat(layout.toSerializable(event(Level.WARN, "test", null)))
                .matches(format(
                        "\\{\"time\":\"" + DATE_PATTERN
                                + "\",\"level\":\"%s\",\"category\":\"o\\.n\\.Console\",\"message\":\"test\"}%n",
                        Level.WARN));
    }

    @Test
    void jsonKeepsTheStackTraceInOneField() {
        Neo4jConsoleLayout layout = Neo4jConsoleLayout.createLayout("JSON", configuration);

        String output = layout.toSerializable(event(Level.ERROR, "failed", newThrowable("stack")));

        assertThat(output)
                .matches(format(
                        "\\{\"time\":\"" + DATE_PATTERN
                                + "\",\"level\":\"%s\",\"category\":\"o\\.n\\.Console\",\"message\":\"failed\",\"stacktrace\":\"stack\"}%n",
                        Level.ERROR));
        assertThat(output).containsOnlyOnce("\n");
    }

    @Test
    void formatIsCaseInsensitive() {
        Neo4jConsoleLayout layout = Neo4jConsoleLayout.createLayout("json", configuration);

        assertThat(layout.toSerializable(event(Level.INFO, "test", null))).contains("\"message\":\"test\"");
    }

    @ParameterizedTest
    @ValueSource(strings = {"NOT_JSON", "MAGICAL"})
    void rejectsAnUnknownFormat(String format) {
        assertThatThrownBy(() -> Neo4jConsoleLayout.createLayout(format, configuration))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(format);
    }

    private static LogEvent event(Level level, String message, Throwable thrown) {
        return Log4jLogEvent.newBuilder()
                .setLoggerName("org.neo4j.Console")
                .setLevel(level)
                .setMessage(new SimpleMessage(message))
                .setThrown(thrown)
                .build();
    }

    private static Throwable newThrowable(String stackTrace) {
        return new Throwable() {
            @Override
            public void printStackTrace(PrintWriter s) {
                s.append(stackTrace);
            }
        };
    }
}
