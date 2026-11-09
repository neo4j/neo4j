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

import java.net.URI;
import java.util.function.Predicate;
import java.util.regex.Pattern;

public final class BedrockEndpoint {
    private static final Predicate<String> AWS_REGION =
            Pattern.compile("^[a-z]{2}(-[a-z]+)+-\\d{1,2}$").asMatchPredicate();

    private BedrockEndpoint() {}

    /**
     * Validates an AWS region and returns it if well-formed.
     *
     * @throws IllegalArgumentException when the value is not an AWS region name
     */
    public static String validRegion(String region) {
        if (region != null && AWS_REGION.test(region)) {
            return region;
        }
        throw new IllegalArgumentException("Not a valid 'region': " + region);
    }

    /**
     * Builds the Bedrock runtime base URI for a region. The region is validated and the resulting host is asserted to
     * be an AWS domain, so a caller-controlled region can never redirect the request to another host.
     */
    public static URI baseUri(String region) {
        final var validated = validRegion(region);
        final var domain = validated.startsWith("cn-") ? "amazonaws.com.cn" : "amazonaws.com";
        final var uri = URI.create("https://bedrock-runtime.%s.%s".formatted(validated, domain));
        if (uri.getRawUserInfo() != null
                || uri.getHost() == null
                || !uri.getHost().endsWith("." + domain)) {
            throw new IllegalArgumentException("Not a valid 'region': " + region);
        }
        return uri;
    }
}
