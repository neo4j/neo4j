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
package org.neo4j.fleetmanagement.utils;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import org.junit.jupiter.api.Test;

class TokenUtilsTest {
    @Test
    void parseTokenIgnoresUnknownFields() throws IOException {
        var json = """
                {
                  "kid": "key",
                  "private_key": "secret",
                  "project_id": "project",
                  "expiry_time": "2030-01-01T00:00:00Z",
                  "future_field": 42
                }
                """;
        var token = Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));

        var apiKey = TokenUtils.parseToken(token);

        assertThat(apiKey.keyId()).isEqualTo("key");
        assertThat(apiKey.privateKey()).isEqualTo("secret");
        assertThat(apiKey.projectId()).isEqualTo("project");
        assertThat(apiKey.expiryTime()).isEqualTo(Instant.parse("2030-01-01T00:00:00Z"));
    }
}
