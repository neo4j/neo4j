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
package org.neo4j.kernel.impl.newapi;

import static java.lang.String.format;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.function.Supplier;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.kernel.api.query.ExecutingQuery;
import org.neo4j.lang.AutoCloseablePlus;

abstract class DefaultCursors {
    private final Collection<CloseableStacktrace> closeables;
    private final boolean trackCursorClose;
    private final boolean traceCursorClose;
    private final Supplier<ExecutingQuery> executingQuerySupplier;

    DefaultCursors(
            Collection<CloseableStacktrace> closeables,
            Config config,
            Supplier<ExecutingQuery> executingQuerySupplier) {
        this.closeables = closeables;
        this.trackCursorClose = config.get(GraphDatabaseInternalSettings.track_cursor_close);
        this.traceCursorClose = config.get(GraphDatabaseInternalSettings.trace_cursors);
        this.executingQuerySupplier = executingQuerySupplier;
    }

    protected <T extends AutoCloseablePlus> T trace(T closeable) {
        if (trackCursorClose) {
            StackTraceElement[] stackTrace = null;
            if (traceCursorClose) {
                stackTrace = Thread.currentThread().getStackTrace();
                stackTrace = Arrays.copyOfRange(stackTrace, 2, stackTrace.length);
            }

            closeables.add(new CloseableStacktrace(closeable, stackTrace, executingQuerySupplier.get()));
        }
        return closeable;
    }

    /**
     * @return A String that describes the executing query: the query id and, when available, the query text obfuscated
     * to the obfuscation level of the query log. The raw query text is never used, so the description is safe to log
     * where raw queries must not appear.
     */
    static String queryDescription(ExecutingQuery query) {
        if (query == null) {
            return "<no executing query>";
        }
        String id = "query-id " + query.internalQueryId();
        return query.obfuscatedQueryText().map(text -> id + ": '" + text + "'").orElse(id);
    }

    public void assertClosed() {
        if (trackCursorClose) {
            for (CloseableStacktrace c : closeables) {
                c.assertClosed();
            }
            closeables.clear();
        }
    }

    static class CloseableStacktrace {
        private final AutoCloseablePlus c;
        private final StackTraceElement[] stackTrace;
        private final ExecutingQuery executingQuery;

        CloseableStacktrace(AutoCloseablePlus c, StackTraceElement[] stackTrace, ExecutingQuery executingQuery) {
            this.c = c;
            this.stackTrace = stackTrace;
            this.executingQuery = executingQuery;
        }

        void assertClosed() {
            if (!c.isClosed()) {
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                PrintStream printStream = new PrintStream(out, false, StandardCharsets.UTF_8);

                if (stackTrace != null) {
                    printStream.println();
                    for (StackTraceElement traceElement : stackTrace) {
                        printStream.println("\tat " + traceElement);
                    }
                } else {
                    String msg = format(
                            " To see stack traces please set '%s' setting to true",
                            GraphDatabaseInternalSettings.trace_cursors.name());
                    printStream.print(msg);
                }
                printStream.println();
                throw new IllegalStateException(format(
                        "Closeable %s was not closed! Allocated by %s%s",
                        c, queryDescription(executingQuery), out.toString(StandardCharsets.UTF_8)));
            }
        }
    }
}
