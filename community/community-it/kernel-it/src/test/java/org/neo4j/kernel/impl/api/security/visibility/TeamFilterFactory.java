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
package org.neo4j.kernel.impl.api.security.visibility;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.neo4j.kernel.api.security.visibility.BoundFilter;
import org.neo4j.kernel.api.security.visibility.Caller;
import org.neo4j.kernel.api.security.visibility.DeclaredInputs;
import org.neo4j.kernel.api.security.visibility.Entity;
import org.neo4j.kernel.api.security.visibility.EntityVisibilityFilter;
import org.neo4j.kernel.api.security.visibility.EntityVisibilityFilterFactory;
import org.neo4j.kernel.api.security.visibility.FilterConfig;
import org.neo4j.kernel.api.security.visibility.FilterContext;
import org.neo4j.kernel.api.security.visibility.VisibilityClass;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * Test filter with declared inputs: each node and relationship has a {@code team} string (the key can be
 * changed with the binding setting {@code property}); a missing one
 * means ALL, anything that is not a string is invalid. A caller sees the entities of the teams it belongs to.
 */
public class TeamFilterFactory implements EntityVisibilityFilterFactory {
    static final Map<String, Set<String>> TEAMS =
            Map.of("alice", Set.of("ALL", "FINANCE"), "bob", Set.of("ALL"), "carol", Set.of());
    static final AtomicLong ACCEPT_CALLS = new AtomicLong();
    static final AtomicLong ACCEPT_CLASS_CALLS = new AtomicLong();

    @Override
    public String name() {
        return "test-team";
    }

    @Override
    public EntityVisibilityFilter create(FilterContext context) {
        String property = context.filterConfig().getString("property", "team");
        return new EntityVisibilityFilter() {
            @Override
            public String version() {
                return "team-1";
            }

            @Override
            public boolean filtersLabel(int labelId) {
                return true;
            }

            @Override
            public boolean filtersRelationshipType(int typeId) {
                return true;
            }

            @Override
            public boolean isProtected(String propertyKey) {
                return false; // the declared input is protected by the kernel
            }

            @Override
            public BoundFilter bind(Caller caller) {
                Set<String> teams = TEAMS.get(caller.user());
                if (teams == null) {
                    return null; // not filtered: a trusted user
                }
                return new BoundFilter() {
                    @Override
                    public boolean accept(Entity entity) {
                        ACCEPT_CALLS.incrementAndGet();
                        String c = team(entity.property(property));
                        return c != null && teams.contains(c);
                    }

                    @Override
                    public boolean acceptClass(VisibilityClass visibilityClass) {
                        ACCEPT_CLASS_CALLS.incrementAndGet();
                        String c = team(visibilityClass.input(0));
                        return c != null && teams.contains(c);
                    }
                };
            }

            @Override
            public DeclaredInputs declaredInputs(FilterConfig config) {
                String key = config.getString("property", "team");
                return new DeclaredInputs() {
                    @Override
                    public String[] nodeKeys() {
                        return new String[] {key};
                    }

                    @Override
                    public String[] relationshipKeys() {
                        return new String[] {key};
                    }

                    @Override
                    public Object classKey(Value[] inputs) {
                        return team(inputs[0]);
                    }
                };
            }
        };
    }

    static String team(Value value) {
        if (value == null || value == Values.NO_VALUE) {
            return "ALL";
        }
        return value instanceof TextValue text ? text.stringValue() : null;
    }
}
