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
package org.neo4j.genai.ai.text.decide;

import java.net.URI;
import java.util.stream.Stream;
import org.neo4j.genai.GenAIConfig;
import org.neo4j.genai.GenAiPluginExtension;
import org.neo4j.genai.ai.ProviderArgs;
import org.neo4j.genai.ai.text.decide.provider.azure.AzureOpenAi;
import org.neo4j.genai.ai.text.decide.provider.bedrock.BedrockConverse;
import org.neo4j.genai.ai.text.decide.provider.openai.OpenAi;
import org.neo4j.genai.ai.text.decide.provider.typesafe.Typesafe;
import org.neo4j.genai.ai.text.decide.provider.vertex.VertexAi;

/**
 * Every decide provider, set up against a WireMock server. The decide functions behave the same whichever provider
 * answers, so the tests of all of them run against all of these, with the WireMock mappings of each provider
 * responding with the same answers.
 */
public final class DecideProviders {
    public static final String OPENAI_CONF = "{ token: 'dummy-openai-token', model: 'gpt-6-luna' }";
    // The same token as OpenAI as they share the mappings
    public static final String AZURE_CONF =
            "{ token: 'dummy-openai-token', resource: 'dummy-resource', model: 'gpt-6-luna' }";
    public static final String TYPESAFE_CONF = "{ token: 'dummy-typesafe-token', model: 'jev-latest' }";
    public static final String BEDROCK_CONF =
            "{ accessKeyId: 'AKIA...', secretAccessKey: 'SECRET', region: 'us-east-1', model: 'some-model' }";
    public static final String VERTEX_CONF =
            "{ token: 'dummy-vertex-token', model: 'gemini-3', region: 'smaland', project: 'astrid' }";

    private DecideProviders() {}

    public static GenAiPluginExtension extension(String wireMockUrl) {
        final var baseUrl = URI.create(wireMockUrl);
        return new GenAiPluginExtension(
                new OpenAi(wireMockUrl + "/v1"),
                new AzureOpenAi(),
                new Typesafe(wireMockUrl + "/v1"),
                new BedrockConverse(p -> baseUrl),
                new VertexAi(p -> baseUrl));
    }

    /** Azure OpenAI speaks the same protocol as OpenAI, so it is pointed at the same mappings. */
    public static void useWireMockForAzure(String wireMockUrl) {
        GenAIConfig.instance().setProperty(GenAIConfig.GENAI_AZURE_OPENAI_BASE_URL, wireMockUrl + "/v1");
    }

    public static Stream<ProviderArgs> all() {
        return Stream.concat(
                Stream.of(new ProviderArgs("openai", OPENAI_CONF), new ProviderArgs("azure-openai", AZURE_CONF)),
                supportingCriteria());
    }

    /** The providers that accept a description of what true and false mean for a predicate. */
    public static Stream<ProviderArgs> supportingCriteria() {
        return Stream.of(
                new ProviderArgs("typesafe", TYPESAFE_CONF),
                new ProviderArgs("bedrock", BEDROCK_CONF),
                new ProviderArgs("vertexai", VERTEX_CONF));
    }

    /** The providers that reject a description of what true and false mean for a predicate. */
    public static Stream<ProviderArgs> notSupportingCriteria() {
        return Stream.of(new ProviderArgs("openai", OPENAI_CONF), new ProviderArgs("azure-openai", AZURE_CONF));
    }
}
