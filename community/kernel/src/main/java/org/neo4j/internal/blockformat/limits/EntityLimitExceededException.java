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
package org.neo4j.internal.blockformat.limits;

import org.neo4j.common.EntityType;
import org.neo4j.gqlstatus.ErrorGqlStatusObject;
import org.neo4j.gqlstatus.ErrorGqlStatusObjectImplementation;
import org.neo4j.gqlstatus.GqlException;
import org.neo4j.gqlstatus.GqlStatusInfoCodes;
import org.neo4j.kernel.api.exceptions.Status;

public final class EntityLimitExceededException extends GqlException implements Status.HasStatus {
    private EntityLimitExceededException(ErrorGqlStatusObject gqlStatusObject, String message) {
        super(gqlStatusObject, message);
    }

    static EntityLimitExceededException exceeded(EntityType type, long max) {
        String typeName =
                switch (type) {
                    case NODE -> "node";
                    case RELATIONSHIP -> "relationship";
                };
        // TODO followup with a new better GQL code
        ErrorGqlStatusObject gql = ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_2DN01)
                .build();
        return new EntityLimitExceededException(
                gql,
                "The transaction makes the database exceed the Community Edition limit of %d %ss. Delete some %ss and try again or upgrade to Enterprise Edition."
                        .formatted(max, typeName, typeName));
    }

    @Override
    public Status status() {
        return Status.Transaction.TransactionHookFailed;
    }
}
