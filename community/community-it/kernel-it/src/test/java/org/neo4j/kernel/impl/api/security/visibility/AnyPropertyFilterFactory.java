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

import java.util.concurrent.atomic.AtomicBoolean;
import org.neo4j.kernel.api.security.visibility.BoundFilter;
import org.neo4j.kernel.api.security.visibility.Caller;
import org.neo4j.kernel.api.security.visibility.EntityVisibilityFilter;
import org.neo4j.kernel.api.security.visibility.EntityVisibilityFilterFactory;
import org.neo4j.kernel.api.security.visibility.FilterContext;
import org.neo4j.values.storable.TextValue;

/**
 * Test filter under the general contract only: for "bob" it hides every entity that has any property whose value is
 * the string "redacted", whatever the property is called.
 */
public class AnyPropertyFilterFactory implements EntityVisibilityFilterFactory {
    @Override
    public String name() {
        return "test-any-property";
    }

    @Override
    public EntityVisibilityFilter create(FilterContext context) {
        return new EntityVisibilityFilter() {
            @Override
            public String version() {
                return "any-property-1";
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
                return propertyKey.equals("note");
            }

            @Override
            public BoundFilter bind(Caller caller) {
                if (!caller.user().equals("bob")) {
                    return null;
                }
                return entity -> {
                    AtomicBoolean redacted = new AtomicBoolean();
                    entity.forEachProperty((key, value) -> {
                        if (value instanceof TextValue text
                                && text.stringValue().equals("redacted")) {
                            redacted.set(true);
                        }
                    });
                    return !redacted.get();
                };
            }
        };
    }
}
