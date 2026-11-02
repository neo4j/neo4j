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
package org.neo4j.genai.ai.text.predicate;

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

class TextPredicateIT {

    @Nested
    @EnabledIfEnvironmentVariable(named = Tokens.OpenAi.TOKEN_ENV, matches = ".*")
    class OpenAi extends TextPredicateITBase {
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
    @EnabledIfEnvironmentVariable(named = Tokens.Typesafe.TOKEN_ENV, matches = ".*")
    class Typesafe extends TextPredicateITBase {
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
}

@ImpermanentDbmsExtension(configurationCallback = "configure")
abstract class TextPredicateITBase implements GenAITestExtension {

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
    void predicateWithoutCriteria() {
        final var query = """
                RETURN ai.text.predicate(
                  'Please fix this right now, the whole site is down!', 'Is the user expressing urgency?',
                  '%s', %s) AS result
                """.formatted(provider(), conf());
        final var rows = db.executeTransactionally(query, params(), consume());
        assertThat(rows).singleElement(resultMap()).extracting("result").isNotNull();
        final var result = rows.getFirst().get("result");

        assertThat(result).isInstanceOf(Double.class);
        assertThat((Double) result).isBetween(0.5, 1.0);
    }

    @Test
    void predicateWithCriteria() {
        if (provider().equals("openai")) {
            return;
        }
        final var conf = conf().replaceAll(
                        "}$",
                        ", criteria: { true: 'The user needs help right away.', false: 'The user is not in a hurry.' } }");
        final var query = """
                RETURN ai.text.predicate(
                  'Please fix this right now, the whole site is down!', 'Is the user expressing urgency?',
                  '%s', %s) AS result
                """.formatted(provider(), conf);
        final var rows = db.executeTransactionally(query, params(), consume());
        assertThat(rows).singleElement(resultMap()).extracting("result").isNotNull();
        final var result = rows.getFirst().get("result");

        assertThat(result).isInstanceOf(Double.class);
        assertThat((Double) result).isBetween(0.5, 1.0);
    }
}
