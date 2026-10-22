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

import java.util.Optional;
import java.util.Set;
import org.neo4j.kernel.database.DatabaseId;
import org.neo4j.kernel.database.NamedDatabaseId;

public class DatabaseHostingProviderDelegate<H extends DatabaseHosting> implements DatabaseHostingProvider<H> {
    private final DatabaseHostingProvider<H> delegate;

    private DatabaseHostingProviderDelegate(DatabaseHostingProvider<H> delegate) {
        this.delegate = delegate;
    }

    public static <H extends DatabaseHosting> DatabaseHostingProviderDelegate<H> delegate(
            DatabaseHostingProvider<H> delegate) {
        return new DatabaseHostingProviderDelegate<>(delegate);
    }

    @Override
    public Optional<H> hosting(NamedDatabaseId namedDatabaseId) {
        return delegate.hosting(namedDatabaseId);
    }

    @Override
    public Optional<H> hosting(DatabaseId databaseId) {
        return delegate.hosting(databaseId);
    }

    @Override
    public Optional<H> hosting(String databaseName) {
        return delegate.hosting(databaseName);
    }

    @Override
    public Set<NamedDatabaseId> hostedDatabases() {
        return delegate.hostedDatabases();
    }
}
