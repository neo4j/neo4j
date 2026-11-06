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
package org.neo4j.internal.blockformat;

import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.neo4j.internal.schema.SchemaCache;

/**
 * Relationship types with an endpoint label constraint on their start or end node, rebuilt on every schema change.
 */
record EndpointConstrainedTypes(IntSet startTypes, IntSet endTypes) {
    static EndpointConstrainedTypes of(SchemaCache schemaCache) {
        return schemaCache.getOrCreateDependantState(
                EndpointConstrainedTypes.class, EndpointConstrainedTypes::build, schemaCache);
    }

    private static EndpointConstrainedTypes build(SchemaCache schemaCache) {
        var startTypes = IntSets.mutable.empty();
        var endTypes = IntSets.mutable.empty();
        for (var constraint : schemaCache.constraints()) {
            if (constraint.isRelationshipEndpointLabelConstraint()) {
                var endpointConstraint = constraint.asRelationshipEndpointLabelConstraint();
                int relTypeId = endpointConstraint.schema().getRelTypeId();
                switch (endpointConstraint.endpointType()) {
                    case START -> startTypes.add(relTypeId);
                    case END -> endTypes.add(relTypeId);
                }
            }
        }
        return new EndpointConstrainedTypes(startTypes.toImmutable(), endTypes.toImmutable());
    }
}
