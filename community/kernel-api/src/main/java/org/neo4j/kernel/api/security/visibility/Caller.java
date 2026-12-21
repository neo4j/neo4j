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
package org.neo4j.kernel.api.security.visibility;

import java.util.Map;
import java.util.Set;

/**
 * What the kernel knows about the caller of a transaction after authorization.
 *
 * <p>In Community Edition {@code userTags}, {@code attributes} and {@code requestedAuthorizations} are empty.
 * Enterprise Edition would fill them from native and plugin user tags, OIDC claims, and a per-query narrowing.
 *
 * @param user the executing user.
 * @param roles the caller's roles.
 * @param userTags user tags, from native tags, authorization plugins or OIDC claims.
 * @param attributes other attributes of the caller.
 * @param requestedAuthorizations an optional per-query narrowing of what the caller asks to see.
 */
public record Caller(
        String user,
        Set<String> roles,
        Set<String> userTags,
        Map<String, Object> attributes,
        Set<String> requestedAuthorizations) {
    public Caller {
        roles = Set.copyOf(roles);
        userTags = Set.copyOf(userTags);
        attributes = Map.copyOf(attributes);
        requestedAuthorizations = Set.copyOf(requestedAuthorizations);
    }
}
