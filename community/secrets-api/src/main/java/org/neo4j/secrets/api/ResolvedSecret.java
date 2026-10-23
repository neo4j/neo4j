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

/**
 * The typed credentials a secret resolves to. Sensitive components are {@link SecretValue}s and must never be written
 * to logs or error messages; non-sensitive components are plain strings. {@link #close()} zeroes the sensitive
 * components, so a resolved secret must be closed once it is no longer needed.
 */
public sealed interface ResolvedSecret extends AutoCloseable {
    @Override
    void close();

    record Aws(String accessKeyId, SecretValue secretAccessKey) implements ResolvedSecret {
        @Override
        public void close() {
            secretAccessKey.close();
        }
    }

    record Gcp(String projectId, SecretValue serviceAccountKey) implements ResolvedSecret {
        @Override
        public void close() {
            serviceAccountKey.close();
        }
    }

    record Azure(String tenantId, String clientId, SecretValue clientSecret) implements ResolvedSecret {
        @Override
        public void close() {
            clientSecret.close();
        }
    }

    record Basic(String user, SecretValue password) implements ResolvedSecret {
        @Override
        public void close() {
            password.close();
        }
    }

    record StringSecret(SecretValue secretString) implements ResolvedSecret {
        @Override
        public void close() {
            secretString.close();
        }
    }
}
