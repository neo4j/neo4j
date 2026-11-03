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
package org.neo4j.internal.schema;

import static org.neo4j.common.EntityType.NODE;

import org.neo4j.common.EntityType;

/**
 * The enum of all the types of constraints that we support.
 * This is the internal version of {@link org.neo4j.graphdb.schema.ConstraintType}.
 * <p>
 * NOTE: The ordinal is used in the hash function for the auto-generated SchemaRule names, so avoid changing the ordinals when modifying this enum.
 */
public enum ConstraintType {
    UNIQUE(true, false, false),
    EXISTS(false, true, false),
    UNIQUE_EXISTS(true, true, false),
    PROPERTY_TYPE(false, false, true),
    RELATIONSHIP_ENDPOINT_LABEL(false, false, false),
    NODE_LABEL_EXISTENCE(false, false, false);

    private final boolean enforcesUniqueness;
    private final boolean enforcesPropertyExistence;
    private final boolean enforcesPropertyType;

    ConstraintType(boolean enforcesUniqueness, boolean enforcesPropertyExistence, boolean enforcesPropertyType) {
        this.enforcesUniqueness = enforcesUniqueness;
        this.enforcesPropertyExistence = enforcesPropertyExistence;
        this.enforcesPropertyType = enforcesPropertyType;
    }

    public boolean enforcesUniqueness() {
        return enforcesUniqueness;
    }

    public boolean enforcesPropertyExistence() {
        return enforcesPropertyExistence;
    }

    public boolean enforcesPropertyType() {
        return enforcesPropertyType;
    }

    public String userDescription(EntityType entityType, EndpointType endpointType) {
        String name = entityType.name();
        String endpointTypeCypherName = null;

        if (endpointType != null) {
            endpointTypeCypherName = switch (endpointType) {
                case START -> "SOURCE";
                case END -> "TARGET";
            };
        }

        return switch (this) {
            case EXISTS -> name + " PROPERTY EXISTENCE";
            case UNIQUE -> entityType == NODE ? "NODE PROPERTY UNIQUENESS" : "RELATIONSHIP PROPERTY UNIQUENESS";
            case UNIQUE_EXISTS -> name + " KEY";
            case PROPERTY_TYPE -> name + " PROPERTY TYPE";
            case RELATIONSHIP_ENDPOINT_LABEL -> "RELATIONSHIP " + endpointTypeCypherName + " LABEL";
            case NODE_LABEL_EXISTENCE -> "NODE LABEL EXISTENCE";
        };
    }
}
