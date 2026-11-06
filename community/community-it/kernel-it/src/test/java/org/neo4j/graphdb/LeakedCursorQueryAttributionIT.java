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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.exceptions.KernelException;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.api.procedure.GlobalProcedures;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.procedure.Context;
import org.neo4j.procedure.Procedure;
import org.neo4j.test.extension.DbmsExtension;
import org.neo4j.test.extension.Inject;

@DbmsExtension
class LeakedCursorQueryAttributionIT {
    @Inject
    private GraphDatabaseAPI db;

    @BeforeEach
    void registerLeakyProcedure() throws KernelException {
        db.getDependencyResolver().resolveDependency(GlobalProcedures.class).registerProcedure(LeakyProcedure.class);
    }

    @Test
    void shouldBlameQueryThatLeakedCursor() {
        // When a query calling a leaky procedure commits with an un-returned pooled cursor
        Throwable failure = catchThrowable(() -> {
            try (Transaction tx = db.beginTx()) {
                consume(tx.execute("CALL test.leak()"));
                tx.commit();
            }
        });

        // Then the failure names the query that allocated the cursor
        assertThat(messagesOf(failure))
                .contains("Not all allocated cursors were returned")
                .contains("test.leak");
    }

    private static void consume(Result result) {
        while (result.hasNext()) {
            result.next();
        }
    }

    private static String messagesOf(Throwable failure) {
        assertThat(failure).isNotNull();
        StringBuilder messages = new StringBuilder();
        for (Throwable current = failure; current != null; current = current.getCause()) {
            messages.append(current).append('\n');
        }
        return messages.toString();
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
    }

    public static class Output {
        public long value;
    }
}
