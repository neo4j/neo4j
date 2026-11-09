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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class BedrockEndpointTest {

    @ParameterizedTest
    @ValueSource(strings = {"us-east-1", "eu-central-2", "ap-southeast-4", "ca-central-1", "us-gov-west-1"})
    void shouldBuildAwsUriForValidRegion(String region) {
        var uri = BedrockEndpoint.baseUri(region);

        assertThat(uri.getHost()).isEqualTo("bedrock-runtime." + region + ".amazonaws.com");
        assertThat(uri.getRawUserInfo()).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"cn-north-1", "cn-northwest-1"})
    void shouldBuildChinaUriForCnRegion(String region) {
        var uri = BedrockEndpoint.baseUri(region);

        assertThat(uri.getScheme()).isEqualTo("https");
        assertThat(uri.getHost()).isEqualTo("bedrock-runtime." + region + ".amazonaws.com.cn");
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(
            strings = {
                "attacker.example/x",
                "x@attacker.example/",
                "x@10.0.0.5:8443/",
                "us-east-1/x",
                "us-east-1:443",
                "us-east-1?x",
                "us-east-1#x",
                "us-east-1.attacker.example",
                "us-east-1\n",
                " us-east-1",
                "US-EAST-1",
                "us-east-",
                "localhost"
            })
    void shouldRejectInvalidRegion(String region) {
        assertThatThrownBy(() -> BedrockEndpoint.baseUri(region))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("Not a valid 'region'");
    }
}
