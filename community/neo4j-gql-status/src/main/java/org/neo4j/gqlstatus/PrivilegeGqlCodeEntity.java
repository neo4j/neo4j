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

import java.util.List;

/*
 Represents those privilege entities for which GQL codes exist for these error scenarios:
 |              | already exists | doesn't exist |
 |--------------|----------------|---------------|
 | User         | 42N12          | 42N09         |
 | Role         | 42N13          | 42N10         |
 | AuthRule     | 42NAE          | 42NAD         |
 | Database     | 42N11          | 42N00         |
 | Composite DB | 42N11          | 42N00         |
 | DB Alias     | 42N11          | 42N00         |
 | Secrets      | 42NAR          | 42NAQ         |

 This allows for compile time type checking
*/
public enum PrivilegeGqlCodeEntity {
    ROLE("Role"),
    USER("User"),
    AUTHRULE("Auth rule"),
    // DB, ALIAS and COMPOSITE produce the exact same GQL status codes, but with different legacy messages.
    DATABASE("Database"),
    DATABASE_ALIAS("Database alias"),
    SECRET("Secret");

    public final String description;

    PrivilegeGqlCodeEntity(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }

    public static ErrorGqlStatusObject entityNotFound(PrivilegeGqlCodeEntity entity, String name, String paramName) {
        return entityNotFound(entity, name, paramName, null);
    }

    public static ErrorGqlStatusObject entityNotFound(
            PrivilegeGqlCodeEntity entity, String name, String paramName, String command) {
        var cause =
                switch (entity) {
                    case USER -> userNotFound(name);
                    case ROLE -> roleNotFound(name);
                    case AUTHRULE -> authRuleNotFound(name);
                    case DATABASE, DATABASE_ALIAS -> databaseNotFound(name);
                    case SECRET -> secretNotFound(name);
                };

        var paramCause = paramName == null
                ? cause
                : ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42N51)
                        .withParam(GqlParams.StringParam.param, paramName)
                        .withCause(cause)
                        .build();

        return command == null
                ? invalidReference(paramCause)
                : invalidReference(ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42NA8)
                        .withParam(GqlParams.StringParam.cmd, command)
                        .withCause(paramCause)
                        .build());
    }

    public static ErrorGqlStatusObject entityAlreadyExists(PrivilegeGqlCodeEntity entity, String name) {
        return switch (entity) {
            case USER -> invalidReference(userAlreadyExists(name));
            case ROLE -> invalidReference(roleAlreadyExists(name));
            case AUTHRULE -> invalidReference(authRuleAlreadyExists(name));
            case DATABASE, DATABASE_ALIAS -> invalidReference(databaseAlreadyExists(name));
            case SECRET -> invalidReference(secretAlreadyExists(name));
        };
    }

    public static ErrorGqlStatusObject databasesAlreadyExists(List<String> names) {
        var cause = ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42N11)
                .withParam(GqlParams.ListParam.dbList, names)
                .build();
        return invalidReference(cause);
    }

    private static ErrorGqlStatusObject invalidReference(ErrorGqlStatusObject cause) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42001)
                .withCause(cause)
                .build();
    }

    private static ErrorGqlStatusObject userNotFound(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42N09)
                .withParam(GqlParams.StringParam.user, name)
                .build();
    }

    private static ErrorGqlStatusObject roleNotFound(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42N10)
                .withParam(GqlParams.StringParam.role, name)
                .build();
    }

    private static ErrorGqlStatusObject authRuleNotFound(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42NAD)
                .withParam(GqlParams.StringParam.authRule, name)
                .build();
    }

    private static ErrorGqlStatusObject databaseNotFound(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42N00)
                .withParam(GqlParams.StringParam.db, name)
                .build();
    }

    private static ErrorGqlStatusObject userAlreadyExists(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42N12)
                .withParam(GqlParams.StringParam.user, name)
                .build();
    }

    private static ErrorGqlStatusObject roleAlreadyExists(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42N13)
                .withParam(GqlParams.StringParam.role, name)
                .build();
    }

    private static ErrorGqlStatusObject authRuleAlreadyExists(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42NAE)
                .withParam(GqlParams.StringParam.authRule, name)
                .build();
    }

    private static ErrorGqlStatusObject databaseAlreadyExists(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42N11)
                .withParam(GqlParams.ListParam.dbList, List.of(name))
                .build();
    }

    private static ErrorGqlStatusObject secretNotFound(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42NAQ)
                .withParam(GqlParams.StringParam.secret, name)
                .build();
    }

    private static ErrorGqlStatusObject secretAlreadyExists(String name) {
        return ErrorGqlStatusObjectImplementation.from(GqlStatusInfoCodes.STATUS_42NAR)
                .withParam(GqlParams.StringParam.secret, name)
                .build();
    }
}
