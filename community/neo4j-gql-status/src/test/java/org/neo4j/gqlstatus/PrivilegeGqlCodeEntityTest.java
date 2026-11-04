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
package org.neo4j.gqlstatus;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class PrivilegeGqlCodeEntityTest {

    private static Stream<Arguments> notFoundEntities() {
        return Stream.of(
                Arguments.of(
                        PrivilegeGqlCodeEntity.USER,
                        "42N09",
                        "error: syntax error or access rule violation - no such user. A user with the name `myName` was not found. Verify that the spelling is correct."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.ROLE,
                        "42N10",
                        "error: syntax error or access rule violation - no such role. A role with the name `myName` was not found. Verify that the spelling is correct."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.AUTHRULE,
                        "42NAD",
                        "error: syntax error or access rule violation - no such auth rule. An auth rule with the name `myName` was not found. Verify that the spelling is correct."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.DATABASE,
                        "42N00",
                        "error: syntax error or access rule violation - graph reference not found. A graph reference with the name `myName` was not found. Verify that the spelling is correct."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.DATABASE_ALIAS,
                        "42N00",
                        "error: syntax error or access rule violation - graph reference not found. A graph reference with the name `myName` was not found. Verify that the spelling is correct."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.SECRET,
                        "42NAQ",
                        "error: syntax error or access rule violation - no such secret. A secret with the name `myName` was not found. Verify that the spelling is correct."));
    }

    private static Stream<Arguments> alreadyExistsEntities() {
        return Stream.of(
                Arguments.of(
                        PrivilegeGqlCodeEntity.USER,
                        "42N12",
                        "error: syntax error or access rule violation - user already exists. A user with the name `myName` already exists."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.ROLE,
                        "42N13",
                        "error: syntax error or access rule violation - role already exists. A role with the name `myName` already exists."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.AUTHRULE,
                        "42NAE",
                        "error: syntax error or access rule violation - auth rule already exists. An auth rule with the name `myName` already exists."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.DATABASE,
                        "42N11",
                        "error: syntax error or access rule violation - graph reference already exists. A graph reference with the name `myName` already exists."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.DATABASE_ALIAS,
                        "42N11",
                        "error: syntax error or access rule violation - graph reference already exists. A graph reference with the name `myName` already exists."),
                Arguments.of(
                        PrivilegeGqlCodeEntity.SECRET,
                        "42NAR",
                        "error: syntax error or access rule violation - secret already exists. A secret with the name `myName` already exists."));
    }

    @ParameterizedTest
    @MethodSource("notFoundEntities")
    void entityNotFoundUsesTheEntityGqlStatus(
            PrivilegeGqlCodeEntity entity, String expectedGqlStatus, String expectedStatusDescription) {
        ErrorGqlStatusObject gql = PrivilegeGqlCodeEntity.entityNotFound(entity, "myName", null);

        assertThat(gql.gqlStatus()).isEqualTo("42001");
        assertThat(gql.cause()).hasValueSatisfying(cause -> {
            assertThat(cause.gqlStatus()).isEqualTo(expectedGqlStatus);
            assertThat(cause.statusDescription()).isEqualTo(expectedStatusDescription);
        });
    }

    @ParameterizedTest
    @MethodSource("alreadyExistsEntities")
    void entityAlreadyExistsUsesTheEntityGqlStatus(
            PrivilegeGqlCodeEntity entity, String expectedGqlStatus, String expectedStatusDescription) {
        ErrorGqlStatusObject gql = PrivilegeGqlCodeEntity.entityAlreadyExists(entity, "myName");

        assertThat(gql.gqlStatus()).isEqualTo("42001");
        assertThat(gql.cause()).hasValueSatisfying(cause -> {
            assertThat(cause.gqlStatus()).isEqualTo(expectedGqlStatus);
            assertThat(cause.statusDescription()).isEqualTo(expectedStatusDescription);
        });
    }

    @Test
    void entityNotFoundWrapsTheCauseInTheParameterAndTheCommandWhenProvided() {
        ErrorGqlStatusObject gql =
                PrivilegeGqlCodeEntity.entityNotFound(PrivilegeGqlCodeEntity.USER, "myUser", "user", "DROP USER");

        assertThat(gql.gqlStatus()).isEqualTo("42001");

        ErrorGqlStatusObject commandCause = gql.cause().orElseThrow();
        assertThat(commandCause.gqlStatus()).isEqualTo("42NA8");
        assertThat(commandCause.statusDescription())
                .isEqualTo(
                        "error: syntax error or access rule violation - invalid reference in command. Invalid reference in command 'DROP USER'.");

        ErrorGqlStatusObject parameterCause = commandCause.cause().orElseThrow();
        assertThat(parameterCause.gqlStatus()).isEqualTo("42N51");
        assertThat(parameterCause.statusDescription())
                .isEqualTo(
                        "error: syntax error or access rule violation - invalid parameter. Invalid parameter $`user`.");

        ErrorGqlStatusObject entityCause = parameterCause.cause().orElseThrow();
        assertThat(entityCause.gqlStatus()).isEqualTo("42N09");
        assertThat(entityCause.statusDescription())
                .isEqualTo(
                        "error: syntax error or access rule violation - no such user. A user with the name `myUser` was not found. Verify that the spelling is correct.");
    }
}
