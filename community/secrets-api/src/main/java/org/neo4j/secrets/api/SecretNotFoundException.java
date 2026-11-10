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
package org.neo4j.secrets.api;

import org.neo4j.exceptions.Neo4jException;
import org.neo4j.gqlstatus.ErrorGqlStatusObject;
import org.neo4j.gqlstatus.ErrorGqlStatusObjectImplementation;
import org.neo4j.gqlstatus.GqlParams;
import org.neo4j.gqlstatus.GqlStatusInfoCodes;
import org.neo4j.kernel.api.exceptions.Status;

/**
 * Thrown when a secret with the requested name does not exist, or when a field of the secret references an external
 * secret that does not exist.
 */
public final class SecretNotFoundException extends Neo4jException {

    private SecretNotFoundException(ErrorGqlStatusObject gqlStatusObject, String message) {
        super(gqlStatusObject, message);
    }

    public static SecretNotFoundException secretNotFound(String name) {
        var gql = ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42NAQ)
                .withParam(GqlParams.StringParam.secret, name)
                .build();
        return new SecretNotFoundException(gql, "The specified secret '%s' does not exist.".formatted(name));
    }

    public static SecretNotFoundException externalSecretReferenceNotFound(String secretName, String field) {
        var gql = ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_22ND6)
                .withParam(GqlParams.StringParam.secret, secretName)
                .build();
        return new SecretNotFoundException(
                gql,
                "Secret '%s' references an external secret that does not exist for field '%s'."
                        .formatted(secretName, field));
    }

    @Override
    public Status status() {
        return Status.Statement.EntityNotFound;
    }
}
