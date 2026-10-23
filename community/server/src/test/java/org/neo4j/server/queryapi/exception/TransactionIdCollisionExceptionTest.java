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

import javax.ws.rs.core.Response;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.neo4j.bolt.fsm.error.BoltDiagnosticRecordProperty;
import org.neo4j.gqlstatus.ErrorGqlStatusObjectImplementation;
import org.neo4j.gqlstatus.GqlParams;
import org.neo4j.gqlstatus.GqlStatusInfoCodes;
import org.neo4j.kernel.api.exceptions.Status;
import org.neo4j.server.configuration.ServerSettings;

class TransactionIdCollisionExceptionTest {

    @Test
    void getMessage() throws Exception {
        var exception = subject();

        Assertions.assertEquals(
                "A transaction identifier collision has been detected whilst creating your"
                        + " transaction. Please retry. If this occurs frequently consider increasing"
                        + " the length of transaction identifier (%s)."
                                .formatted(ServerSettings.transaction_id_length.name()),
                exception.getMessage());
    }

    @Test
    void legacyMessage() throws Exception {
        var exception = subject();

        Assertions.assertEquals(
                "A transaction identifier collision has been detected whilst creating your"
                        + " transaction. Please retry. If this occurs frequently consider increasing"
                        + " the length of transaction identifier (%s)."
                                .formatted(ServerSettings.transaction_id_length.name()),
                exception.legacyMessage());
    }

    @Test
    void status() throws Exception {
        var exception = subject();

        Assertions.assertEquals(Status.Request.ResourceExhaustion, exception.status());
    }

    @Test
    void httpStatus() throws Exception {
        var exception = subject();

        Assertions.assertEquals(Response.Status.BAD_REQUEST, exception.httpStatus());
    }

    @Test
    void gqlStatusObject() throws Exception {
        var exception = subject();

        Assertions.assertEquals(
                ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_25N18)
                        .withParam(GqlParams.StringParam.cfgSetting, ServerSettings.transaction_id_length.name())
                        .withDiagnosticRecordProperty(BoltDiagnosticRecordProperty.IDEMPOTENT, true)
                        .build(),
                exception.gqlStatusObject());
    }

    private static TransactionIdCollisionException subject() {
        return new TransactionIdCollisionException();
    }
}
