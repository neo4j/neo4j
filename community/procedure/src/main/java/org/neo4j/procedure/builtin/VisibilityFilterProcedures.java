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
package org.neo4j.procedure.builtin;

import static org.neo4j.procedure.Mode.DBMS;
import static org.neo4j.procedure.Mode.READ;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.impl.api.security.visibility.VisibilityFilterService;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.procedure.Admin;
import org.neo4j.procedure.Context;
import org.neo4j.procedure.Description;
import org.neo4j.procedure.Name;
import org.neo4j.procedure.Procedure;

/**
 * Procedures that bind an entity visibility filter to the current database. They stand in for administration
 * commands such as {@code CREATE VISIBILITY FILTER}, whose binding would be stored in the system database.
 */
public class VisibilityFilterProcedures {
    @Context
    public GraphDatabaseAPI db;

    @Context
    public KernelTransaction ktx;

    @Admin
    @Description("Binds an entity visibility filter to the current database, replacing any binding, and rebuilds its "
            + "visibility class store. Writes to the database wait while the store is rebuilt.")
    @Procedure(name = "db.visibility.bind", mode = DBMS)
    public Stream<BindingResult> bind(
            @Name(value = "filter", description = "The name of an installed filter.") String filter,
            @Name(
                            value = "config",
                            defaultValue = "{}",
                            description =
                                    "The binding's settings, passed to the filter. The optional lists "
                                            + "declaredNodeInputs and declaredRelationshipInputs must match what the filter declares.")
                    Map<String, Object> config)
            throws IOException {
        VisibilityFilterService service = service();
        return Stream.of(new BindingResult(service.bind(filter, config, ktx.securityContext())));
    }

    @Admin
    @Description("Removes the entity visibility filter from the current database.")
    @Procedure(name = "db.visibility.unbind", mode = DBMS)
    public void unbind() throws IOException {
        service().unbind(ktx.securityContext());
    }

    @Description("Shows the entity visibility filter bound to the current database, if any.")
    @Procedure(name = "db.visibility.show", mode = READ)
    public Stream<BindingResult> show() {
        VisibilityFilterService.BindingInfo info = service().show();
        return info == null ? Stream.empty() : Stream.of(new BindingResult(info));
    }

    private VisibilityFilterService service() {
        return db.getDependencyResolver()
                .resolveOptionalDependency(VisibilityFilterService.class)
                .orElseThrow(() -> new IllegalStateException(
                        "Entity visibility filters are not available on database " + db.databaseName()));
    }

    public static class BindingResult {
        public final String filter;
        public final String version;
        public final Map<String, Object> config;
        public final List<String> declaredNodeInputs;
        public final List<String> declaredRelationshipInputs;
        public final boolean classStore;
        public final long classes;

        BindingResult(VisibilityFilterService.BindingInfo info) {
            this.filter = info.filter();
            this.version = info.version();
            this.config = info.config();
            this.declaredNodeInputs = info.declaredNodeInputs();
            this.declaredRelationshipInputs = info.declaredRelationshipInputs();
            this.classStore = info.classStore();
            this.classes = info.classes();
        }
    }
}
