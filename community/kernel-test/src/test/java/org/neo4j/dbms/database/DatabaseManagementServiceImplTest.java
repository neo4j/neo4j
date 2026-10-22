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
package org.neo4j.dbms.database;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.kernel.database.DatabaseIdFactory.from;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.dbms.api.DatabaseNotFoundException;
import org.neo4j.dbms.api.DatabaseNotFoundHelper;
import org.neo4j.kernel.database.DatabaseId;
import org.neo4j.kernel.database.NamedDatabaseId;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.kernel.internal.event.GlobalTransactionEventListeners;
import org.neo4j.kernel.lifecycle.Lifecycle;
import org.neo4j.kernel.monitoring.DatabaseEventListeners;
import org.neo4j.logging.InternalLog;
import org.neo4j.monitoring.ExceptionHandlerService;

class DatabaseManagementServiceImplTest {
    private final NamedDatabaseId withDatabase = from("with-database", UUID.randomUUID());
    private final NamedDatabaseId withoutDatabase = from("without-database", UUID.randomUUID());
    private final GraphDatabaseAPI facade = mock(GraphDatabaseAPI.class);

    private final DatabaseManagementServiceImpl managementService = new DatabaseManagementServiceImpl(
            new MapHostingProvider(Map.of(
                    withDatabase, new Hosting(Optional.of(contextWith(facade))),
                    withoutDatabase, new Hosting(Optional.empty()))),
            mock(Lifecycle.class),
            mock(DatabaseEventListeners.class),
            mock(GlobalTransactionEventListeners.class),
            mock(InternalLog.class),
            Config.defaults(),
            mock(ExceptionHandlerService.class));

    @Test
    void shouldListHostingsWithAndWithoutADatabase() {
        assertThat(managementService.listDatabases()).containsExactly(withDatabase.name(), withoutDatabase.name());
    }

    @Test
    void shouldReturnTheFacadeOfAHostingWithADatabase() {
        assertThat(managementService.database(withDatabase.name())).isSameAs(facade);
    }

    @Test
    void shouldExplainThatAHostingHasNoDatabase() {
        assertThatThrownBy(() -> managementService.database(withoutDatabase.name()))
                .isInstanceOf(DatabaseNotFoundException.class)
                .hasMessage(DatabaseNotFoundHelper.hostedWithoutDatabase(withoutDatabase.name())
                        .getMessage());
    }

    @Test
    void shouldReportANameThatIsNotHostedAsMissing() {
        assertThatThrownBy(() -> managementService.database("not-hosted"))
                .isInstanceOf(DatabaseNotFoundException.class)
                .hasMessage(DatabaseNotFoundHelper.databaseDoesNotExist("not-hosted")
                        .getMessage());
    }

    private static DatabaseContext contextWith(GraphDatabaseAPI facade) {
        var context = mock(DatabaseContext.class);
        when(context.databaseFacade()).thenReturn(facade);
        return context;
    }

    private record Hosting(Optional<DatabaseContext> databaseContext) implements DatabaseHosting {
        @Override
        public DependencyResolver dependencies() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isStarted() {
            return true;
        }
    }

    private record MapHostingProvider(Map<NamedDatabaseId, Hosting> hostings)
            implements DatabaseHostingProvider<Hosting> {
        @Override
        public Optional<Hosting> hosting(NamedDatabaseId namedDatabaseId) {
            return Optional.ofNullable(hostings.get(namedDatabaseId));
        }

        @Override
        public Optional<Hosting> hosting(DatabaseId databaseId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Hosting> hosting(String databaseName) {
            return hostings.keySet().stream()
                    .filter(id -> id.name().equals(databaseName))
                    .findFirst()
                    .map(hostings::get);
        }

        @Override
        public Set<NamedDatabaseId> hostedDatabases() {
            return hostings.keySet();
        }
    }
}
