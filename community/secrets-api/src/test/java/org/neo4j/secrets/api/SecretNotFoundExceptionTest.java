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

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.neo4j.kernel.api.exceptions.Status;

class SecretNotFoundExceptionTest {

    @Test
    void shouldDescribeTheMissingSecret() {
        SecretNotFoundException exception = SecretNotFoundException.secretNotFound("mySecret");

        assertThat(exception).hasMessage("The specified secret 'mySecret' does not exist.");
        assertThat(exception.status()).isEqualTo(Status.Statement.EntityNotFound);
        assertThat(exception.gqlStatusObject().gqlStatus()).isEqualTo("42NAQ");
        assertThat(exception.gqlStatusObject().statusDescription())
                .isEqualTo(
                        "error: syntax error or access rule violation - no such secret. A secret with the name `mySecret` was not found. Verify that the spelling is correct.");
    }

    @Test
    void shouldDescribeTheMissingExternalSecretReference() {
        SecretNotFoundException exception =
                SecretNotFoundException.externalSecretReferenceNotFound("mySecret", "password");

        assertThat(exception)
                .hasMessage(
                        "Secret 'mySecret' references an external secret that does not exist for field 'password'.");
        assertThat(exception.status()).isEqualTo(Status.Statement.EntityNotFound);
        assertThat(exception.gqlStatusObject().gqlStatus()).isEqualTo("22ND6");
        assertThat(exception.gqlStatusObject().statusDescription())
                .isEqualTo(
                        "error: data exception - external secret reference does not exist. The secret `mySecret` references an external secret that does not exist.");
    }
}
