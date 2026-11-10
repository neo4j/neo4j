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

import org.neo4j.graphdb.security.AuthorizationViolationException;
import org.neo4j.internal.kernel.api.security.SecurityContext;

/**
 * The secrets manager. Returns the secrets stored in the system database as instances of their type, with the values
 * that their external secret references resolve to. Community ships a no-op implementation since secrets are an
 * enterprise feature; the real implementation is enterprise only.
 */
public interface Secrets {
    /**
     * Returns the secret with the given name as an instance of its type, from which the fields of the secret can be
     * read - e.g. {@code getSecret(name).user()} for a basic secret or {@code getSecret(name).secretString()} for a
     * string secret. The {@code ACCESS SECRET} privilege is enforced for the given security context. The caller must
     * close the returned secret.
     *
     * @throws SecretNotFoundException if no secret with the given name exists, or if a field of the secret references
     *         an external secret that does not exist.
     * @throws AuthorizationViolationException if the security context does not allow
     *         {@code ACCESS SECRET} on the secret.
     */
    ResolvedSecret getSecret(String name, SecurityContext securityContext);
}
