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

import static java.util.Objects.requireNonNull;

import java.util.Optional;
import org.neo4j.common.DependencyResolver;
import org.neo4j.kernel.database.Database;
import org.neo4j.kernel.internal.GraphDatabaseAPI;

public class StandaloneDatabaseContext implements DatabaseContext, DatabaseHosting {
    private final Database database;
    private final GraphDatabaseAPI databaseFacade;
    private volatile Throwable failureCause;

    public StandaloneDatabaseContext(Database database) {
        requireNonNull(database);
        this.database = database;
        this.databaseFacade = database.getDatabaseAPI();
    }

    @Override
    public Database database() {
        return database;
    }

    @Override
    public GraphDatabaseAPI databaseFacade() {
        return databaseFacade;
    }

    @Override
    public DependencyResolver dependencies() {
        return database.getDependencyResolver();
    }

    @Override
    public boolean isStarted() {
        return database.isStarted();
    }

    @Override
    public Optional<StandaloneDatabaseContext> databaseContext() {
        return Optional.of(this);
    }

    public void fail(Throwable failureCause) {
        this.failureCause = failureCause;
    }

    public boolean isFailed() {
        return failureCause != null;
    }

    public Throwable failureCause() {
        return failureCause;
    }

    public void clearFailure() {
        failureCause = null;
    }
}
