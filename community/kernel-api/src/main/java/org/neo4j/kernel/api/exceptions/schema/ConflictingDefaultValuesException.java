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
package org.neo4j.kernel.api.exceptions.schema;

import static java.lang.String.format;

import org.neo4j.common.EntityType;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.exceptions.KernelException;
import org.neo4j.gqlstatus.ErrorGqlStatusObject;
import org.neo4j.gqlstatus.ErrorGqlStatusObjectImplementation;
import org.neo4j.gqlstatus.GqlParams;
import org.neo4j.gqlstatus.GqlStatusInfoCodes;
import org.neo4j.internal.schema.constraints.TypeConstraintDescriptor;
import org.neo4j.kernel.api.exceptions.Status;

/**
 * Thrown when an entity has multiple type constraints that all define a default value for the same property,
 * making the default value to generate for that property ambiguous.
 */
public final class ConflictingDefaultValuesException extends KernelException {
    private ConflictingDefaultValuesException(
            ErrorGqlStatusObject gqlStatusObject,
            TypeConstraintDescriptor constraint,
            TypeConstraintDescriptor conflictingConstraint,
            long entityId,
            TokenNameLookup tokenNameLookup) {
        super(
                gqlStatusObject,
                Status.Schema.ConstraintValidationFailed,
                constructUserMessage(constraint, conflictingConstraint, entityId, tokenNameLookup));
    }

    public static ConflictingDefaultValuesException conflictingDefaultValues(
            TypeConstraintDescriptor constraint,
            TypeConstraintDescriptor conflictingConstraint,
            long entityId,
            TokenNameLookup tokenNameLookup) {
        var gql = ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_22NCH)
                .withParam(
                        GqlParams.StringParam.entityType,
                        constraint.schema().entityType().name())
                .withParam(GqlParams.NumberParam.entityId, entityId)
                .withParam(
                        GqlParams.StringParam.propKey,
                        tokenNameLookup.propertyKeyGetName(constraint.schema().getPropertyId()))
                .withParam(GqlParams.StringParam.constrDescrOrName1, constraint.userDescription(tokenNameLookup))
                .withParam(
                        GqlParams.StringParam.constrDescrOrName2,
                        conflictingConstraint.userDescription(tokenNameLookup))
                .build();
        return new ConflictingDefaultValuesException(gql, constraint, conflictingConstraint, entityId, tokenNameLookup);
    }

    public static String conflictingDefaultValuesMessage(
            String entityDescription,
            String propertyKeyName,
            String constraintDescription,
            String conflictingConstraintDescription) {
        return format(
                "%s has more than one default value for the property `%s`, defined by the constraints %s and %s.",
                entityDescription, propertyKeyName, constraintDescription, conflictingConstraintDescription);
    }

    private static String constructUserMessage(
            TypeConstraintDescriptor constraint,
            TypeConstraintDescriptor conflictingConstraint,
            long entityId,
            TokenNameLookup tokenNameLookup) {
        return conflictingDefaultValuesMessage(
                (constraint.schema().entityType() == EntityType.NODE ? "Node" : "Relationship") + "(" + entityId + ")",
                tokenNameLookup.propertyKeyGetName(constraint.schema().getPropertyId()),
                constraint.userDescription(tokenNameLookup),
                conflictingConstraint.userDescription(tokenNameLookup));
    }
}
