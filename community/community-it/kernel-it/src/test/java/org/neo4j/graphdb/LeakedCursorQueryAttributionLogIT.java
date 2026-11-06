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

import static org.neo4j.configuration.GraphDatabaseInternalSettings.fail_on_leaked_cursors;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.log_leaked_cursors;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.track_cursor_close;

import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.exceptions.KernelException;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.api.procedure.GlobalProcedures;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.logging.AssertableLogProvider;
import org.neo4j.logging.LogAssertions;
import org.neo4j.procedure.Context;
import org.neo4j.procedure.Procedure;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.extension.DbmsExtension;
import org.neo4j.test.extension.ExtensionCallback;
import org.neo4j.test.extension.Inject;

@DbmsExtension(configurationCallback = "configure")
class LeakedCursorQueryAttributionLogIT {
    private final AssertableLogProvider logProvider = new AssertableLogProvider();

    @Inject
    private GraphDatabaseAPI db;

    @ExtensionCallback
    void configure(TestDatabaseManagementServiceBuilder builder) {
        builder.setConfig(log_leaked_cursors, true)
                .setConfig(fail_on_leaked_cursors, false)
                .setConfig(track_cursor_close, false)
                .setInternalLogProvider(logProvider);
    }

    @BeforeEach
    void registerLeakyProcedure() throws KernelException {
        db.getDependencyResolver().resolveDependency(GlobalProcedures.class).registerProcedure(LeakyProcedure.class);
    }

    @Test
    void shouldBlameQueryThatLeakedCursor() {
        // When a query calling a leaky procedure runs with logging rather than failure
        try (Transaction tx = db.beginTx()) {
            consume(tx.execute("CALL test.leak()"));
            tx.commit();
        }

        // Then the report names the query that allocated the leaked cursor
        LogAssertions.assertThat(logProvider)
                .containsMessageWithAll("Not all allocated cursors were returned", "CALL test.leak()");
    }

    @Test
    void shouldReportEveryQueryThatCouldHaveLeaked() {
        // When two queries in the same transaction each leave a cursor of the same kind un-returned
        try (Transaction tx = db.beginTx()) {
            consume(tx.execute("CALL test.leak()"));
            consume(tx.execute("CALL test.leak2()"));
            tx.commit();
        }

        // Then the report names both queries, with the number of cursors each leaked
        LogAssertions.assertThat(logProvider)
                .containsMessageWithAll(
                        "Not all allocated cursors were returned", "node: 2", "CALL test.leak()", "CALL test.leak2()");
    }

    @Test
    void shouldNotBlameHarmlessQueryRunAfterLeak() {
        // When a leaky query is followed by a harmless node scan in the same transaction
        try (Transaction tx = db.beginTx()) {
            consume(tx.execute("CALL test.leak()"));
            consume(tx.execute("MATCH (n) RETURN n"));
            tx.commit();
        }

        // Then the reports still name the leaky query, never the harmless scan that allocates and returns its own
        // node cursor afterwards
        LogAssertions.assertThat(logProvider)
                .containsMessageWithAll("Not all allocated cursors were returned", "CALL test.leak()")
                .doesNotContainMessageWithAll("Not all allocated cursors were returned", "MATCH (n) RETURN n");
    }

    private static void consume(Result result) {
        try (result) {
            while (result.hasNext()) {
                result.next();
            }
        }
    }

    public static class LeakyProcedure {
        @Context
        public KernelTransaction kernelTransaction;

        @Procedure("test.leak")
        public Stream<Output> leak() {
            kernelTransaction
                    .cursors()
                    .allocateNodeCursor(kernelTransaction.cursorContext(), kernelTransaction.memoryTracker());
            return Stream.empty();
        }

        @Procedure("test.leak2")
        public Stream<Output> leak2() {
            kernelTransaction
                    .cursors()
                    .allocateNodeCursor(kernelTransaction.cursorContext(), kernelTransaction.memoryTracker());
            return Stream.empty();
        }
    }

    public static class Output {
        public long value;
    }
}
