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

class ResolvedSecretTest {
    @Test
    void shouldZeroTheSensitiveComponentsOfAnAwsSecretOnClose() {
        ResolvedSecret.Aws secret = new ResolvedSecret.Aws("id", SecretValue.fromChars("key".toCharArray()));

        secret.close();

        assertThat(secret.accessKeyId()).isEqualTo("id");
        assertThat(secret.secretAccessKey().isZeroed()).isTrue();
    }

    @Test
    void shouldZeroTheSensitiveComponentsOfAGcpSecretOnClose() {
        ResolvedSecret.Gcp secret = new ResolvedSecret.Gcp("project", SecretValue.fromChars("key".toCharArray()));

        secret.close();

        assertThat(secret.projectId()).isEqualTo("project");
        assertThat(secret.serviceAccountKey().isZeroed()).isTrue();
    }

    @Test
    void shouldZeroTheSensitiveComponentsOfAnAzureSecretOnClose() {
        ResolvedSecret.Azure secret =
                new ResolvedSecret.Azure("tenant", "client", SecretValue.fromChars("secret".toCharArray()));

        secret.close();

        assertThat(secret.tenantId()).isEqualTo("tenant");
        assertThat(secret.clientId()).isEqualTo("client");
        assertThat(secret.clientSecret().isZeroed()).isTrue();
    }

    @Test
    void shouldZeroTheSensitiveComponentsOfABasicSecretOnClose() {
        ResolvedSecret.Basic secret = new ResolvedSecret.Basic("bob", SecretValue.fromChars("pw".toCharArray()));

        secret.close();

        assertThat(secret.user()).isEqualTo("bob");
        assertThat(secret.password().isZeroed()).isTrue();
    }

    @Test
    void shouldZeroAStringSecretOnClose() {
        ResolvedSecret.StringSecret secret =
                new ResolvedSecret.StringSecret(SecretValue.fromChars("s3cret".toCharArray()));

        secret.close();

        assertThat(secret.secretString().isZeroed()).isTrue();
    }

    @Test
    void shouldTolerateClosingTwice() {
        ResolvedSecret.Basic secret = new ResolvedSecret.Basic("bob", SecretValue.fromChars("pw".toCharArray()));

        secret.close();
        secret.close();

        assertThat(secret.password().isZeroed()).isTrue();
    }

    @Test
    void shouldNeverPrintTheSensitiveContents() {
        ResolvedSecret.Basic secret = new ResolvedSecret.Basic("bob", SecretValue.fromChars("pw".toCharArray()));

        assertThat(secret.user()).isEqualTo("bob");
        assertThat(secret.password()).hasToString("***");

        secret.close();
    }
}
