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

import org.neo4j.internal.kernel.api.security.SecurityContext;

/**
 * The community secrets manager: secrets are an enterprise feature, so returning one always fails.
 */
public final class UnsupportedSecrets implements Secrets {
    public static final String ERROR_MESSAGE = "Secrets are only available in Neo4j Enterprise Edition.";

    public static final UnsupportedSecrets INSTANCE = new UnsupportedSecrets();

    private UnsupportedSecrets() {}

    @Override
    public ResolvedSecret getSecret(String name, SecurityContext securityContext) {
        throw new UnsupportedOperationException(ERROR_MESSAGE);
    }
}
