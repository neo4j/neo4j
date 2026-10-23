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
package org.neo4j.server.queryapi.exception;

import static java.lang.String.format;

import javax.ws.rs.core.Response;
import org.neo4j.gqlstatus.ErrorGqlStatusObjectImplementation;
import org.neo4j.gqlstatus.GqlParams;
import org.neo4j.gqlstatus.GqlStatusInfoCodes;
import org.neo4j.kernel.api.exceptions.Status;

public class TransactionNotFoundException extends QueryApiException {
    public TransactionNotFoundException(String transactionId) {
        super(
                format(
                        "Transaction with Id: \"%s\" was not found. It may have timed out and therefore"
                                + " rolled back or the routing header \'neo4j-cluster-affinity\' was not provided.",
                        transactionId),
                ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_25N04)
                        .withParam(GqlParams.StringParam.transactionId, transactionId)
                        .build(),
                Status.Request.Invalid,
                Response.Status.NOT_FOUND);
    }
}
