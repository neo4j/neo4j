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
package org.neo4j.genai.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public abstract class AbstractBedrockUriResolverTest {

    /** Resolves the base URI using the default resolver of the provider under test. */
    protected abstract URI resolve(String region);

    @ParameterizedTest
    @ValueSource(strings = {"us-east-1", "cn-north-1"})
    void shouldResolveAwsHost(String region) {
        assertThat(resolve(region).getHost()).startsWith("bedrock-runtime." + region + ".amazonaws.com");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "attacker.example/x",
                "x@attacker.example/",
                "x@10.0.0.5:8443/",
                "attacker.example:443",
                "attacker.example?x",
                "attacker.example#x"
            })
    void shouldRejectRegionThatChangesHost(String region) {
        assertThatThrownBy(() -> resolve(region)).isInstanceOf(IllegalArgumentException.class);
    }
}
