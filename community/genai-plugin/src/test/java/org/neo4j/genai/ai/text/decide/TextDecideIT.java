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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.Map;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.genai.ai.Tokens;
import org.neo4j.genai.util.GenAITestExtension;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.extension.ExtensionCallback;
import org.neo4j.test.extension.ImpermanentDbmsExtension;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.utils.TestDirectory;

class TextDecideIT {

    @Nested
    @EnabledIfEnvironmentVariable(named = Tokens.OpenAi.TOKEN_ENV, matches = ".*")
    class OpenAi extends TextDecideITBase {
        @Override
        Map<String, Object> params() {
            return Map.of("token", System.getenv(Tokens.OpenAi.TOKEN_ENV));
        }

        @Override
        String conf() {
            return "{ token: $token, model: 'gpt-6-luna' }";
        }
    }

    @Nested
    @EnabledIfEnvironmentVariable(named = Tokens.AzureOpenAi.TOKEN_ENV, matches = ".*")
    @EnabledIfEnvironmentVariable(named = Tokens.AzureOpenAi.RESOURCE_ENV, matches = ".*")
    class AzureOpenAi extends TextDecideITBase {
        @Override
        String provider() {
            return "azure-openai";
        }

        @Override
        Map<String, Object> params() {
            return Map.of(
                    "token",
                    System.getenv(Tokens.AzureOpenAi.TOKEN_ENV),
                    "resource",
                    System.getenv(Tokens.AzureOpenAi.RESOURCE_ENV));
        }

        @Override
        String conf() {
            return "{ token: $token, resource: $resource, model: 'gpt-6-luna' }";
        }
    }

    @Nested
    @EnabledIfEnvironmentVariable(named = Tokens.Typesafe.TOKEN_ENV, matches = ".*")
    class Typesafe extends TextDecideITBase {
        @Override
        String provider() {
            return "typesafe";
        }

        @Override
        Map<String, Object> params() {
            return Map.of("token", System.getenv(Tokens.Typesafe.TOKEN_ENV));
        }

        @Override
        String conf() {
            return "{ token: $token, model: 'jev-latest' }";
        }
    }

    @Nested
    @EnabledIfEnvironmentVariable(named = Tokens.Bedrock.ACCESS_KEY_ENV, matches = ".*")
    @EnabledIfEnvironmentVariable(named = Tokens.Bedrock.SECRET_ACCESS_KEY_ENV, matches = ".*")
    class Bedrock extends TextDecideITBase {
        @Override
        String provider() {
            return "bedrock";
        }

        @Override
        Map<String, Object> params() {
            return Map.of(
                    "key",
                    System.getenv(Tokens.Bedrock.ACCESS_KEY_ENV),
                    "secret",
                    System.getenv(Tokens.Bedrock.SECRET_ACCESS_KEY_ENV));
        }

        @Override
        String conf() {
            return "{ accessKeyId: $key, secretAccessKey: $secret, region: 'us-east-1', model: 'amazon.nova-micro-v1:0' }";
        }
    }

    @Nested
    @EnabledIfEnvironmentVariable(named = Tokens.Vertex.TOKEN_ENV, matches = ".*")
    @EnabledIfEnvironmentVariable(named = Tokens.Vertex.PROJECT_ENV, matches = ".*")
    class VertexAi extends TextDecideITBase {
        @Override
        String provider() {
            return "vertexai";
        }

        @Override
        Map<String, Object> params() {
            return Map.of(
                    "token",
                    System.getenv(Tokens.Vertex.TOKEN_ENV),
                    "project",
                    System.getenv(Tokens.Vertex.PROJECT_ENV),
                    "region",
                    System.getenv(Tokens.Vertex.REGION_ENV));
        }

        @Override
        String conf() {
            var isApiKeyEnv = System.getenv(Tokens.Vertex.IS_API_KEY);
            var tokenOrKey = isApiKeyEnv != null && isApiKeyEnv.equalsIgnoreCase("true") ? "apiKey" : "token";
            return "{ %s: $token, model: 'gemini-2.5-flash-lite', region: $region, project: $project }"
                    .formatted(tokenOrKey);
        }
    }
}

@ImpermanentDbmsExtension(configurationCallback = "configure")
abstract class TextDecideITBase implements GenAITestExtension {

    @Inject
    GraphDatabaseAPI db;

    @Inject
    TestDirectory testDirectory;

    abstract Map<String, Object> params();

    abstract String conf();

    String provider() {
        return "openai";
    }

    @ExtensionCallback
    public void configure(TestDatabaseManagementServiceBuilder builder) throws IOException {
        installPlugin(testDirectory);
        builder.setConfig(GraphDatabaseSettings.default_language, GraphDatabaseSettings.CypherVersion.Cypher25);
        // Avoid logging the tokens
        builder.setConfig(GraphDatabaseSettings.log_queries_parameter_logging_enabled, false);
    }

    @Test
    @SuppressWarnings("unchecked")
    void decideAllQuestionTypes() {
        final var query = """
                WITH %s AS conf, {
                  department: {
                    type: 'choice',
                    instructions: 'Which department should handle this complaint?',
                    choices: {
                      billing: 'Payments, invoices, and refunds.',
                      technical: 'Problems using the product.',
                      shipping: 'Delivery and tracking.',
                      other: 'Requests outside these categories.'
                    }
                  },
                  is_urgent: { type: 'predicate', instructions: 'Is the user expressing urgency?' },
                  severity: {
                    type: 'score',
                    instructions: 'How severe is the issue?',
                    levels: ['Low', 'Medium', 'High']
                  }
                } AS questions
                RETURN ai.text.decide('I was charged twice for my order.', questions, '%s', conf) AS result
                """.formatted(conf(), provider());
        final var rows = db.executeTransactionally(query, params(), consume());
        assertThat(rows).singleElement(resultMap()).extracting("result").isNotNull();
        final var result = (Map<String, Map<String, Object>>) rows.getFirst().get("result");

        assertThat(result).containsOnlyKeys("department", "is_urgent", "severity");

        assertThat(result.get("department"))
                .containsEntry("type", "choice")
                .containsEntry("choice", "billing")
                .containsKeys("confidence", "probabilities");
        assertThat((Map<String, Double>) result.get("department").get("probabilities"))
                .containsOnlyKeys("billing", "technical", "shipping", "other");

        assertThat(result.get("is_urgent")).containsEntry("type", "predicate").containsKey("probability");

        assertThat(result.get("severity"))
                .containsEntry("type", "score")
                .containsKeys("score", "confidence", "probabilities");
        assertThat((Map<String, Double>) result.get("severity").get("probabilities"))
                .containsOnlyKeys("Low", "Medium", "High");
    }
}
