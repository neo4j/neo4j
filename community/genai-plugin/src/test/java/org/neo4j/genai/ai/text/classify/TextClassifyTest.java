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
package org.neo4j.genai.ai.text.classify;

import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.tomakehurst.wiremock.WireMockServer;
import java.io.IOException;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ArgumentsSource;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.genai.GenAiPluginExtension;
import org.neo4j.genai.ai.ProviderArgs;
import org.neo4j.genai.ai.ProviderArguments;
import org.neo4j.genai.ai.text.decide.provider.openai.OpenAi;
import org.neo4j.genai.ai.text.decide.provider.typesafe.Typesafe;
import org.neo4j.genai.util.GenAITestExtension;
import org.neo4j.graphdb.QueryExecutionException;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.extension.ExtensionCallback;
import org.neo4j.test.extension.ImpermanentDbmsExtension;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.utils.TestDirectory;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@ImpermanentDbmsExtension(configurationCallback = "configure")
public class TextClassifyTest implements GenAITestExtension {

    private static final String CONF = "{ token: 'dummy-openai-token', model: 'gpt-6-luna' }";
    private static final String TYPESAFE_CONF = "{ token: 'dummy-typesafe-token', model: 'jev-latest' }";

    @Inject
    private GraphDatabaseAPI db;

    @Inject
    private TestDirectory testDirectory;

    private WireMockServer wireMock;

    @ExtensionCallback
    public void configure(TestDatabaseManagementServiceBuilder builder) throws IOException {
        installPlugin(testDirectory);
        this.wireMock = new WireMockServer(options()
                .dynamicPort()
                .usingFilesUnderClasspath("wiremock/classify")
                .http2PlainDisabled(true));
        this.wireMock.start();
        builder.addExtension(new GenAiPluginExtension(
                new OpenAi(this.wireMock.baseUrl() + "/v1"), new Typesafe(this.wireMock.baseUrl() + "/v1")));
        builder.setConfig(GraphDatabaseSettings.default_language, GraphDatabaseSettings.CypherVersion.Cypher25);
    }

    @AfterAll
    void stopWireMock() {
        if (this.wireMock != null) this.wireMock.stop();
    }

    static class Providers implements ProviderArguments {
        @Override
        public Stream<ProviderArgs> providers() {
            return Stream.of(new ProviderArgs("openai", CONF), new ProviderArgs("typesafe", TYPESAFE_CONF));
        }
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(Providers.class)
    void choicesAsListUseDefaultInstructions(ProviderArgs args) {
        final var query = "RETURN ai.text.classify('I love it!', ['positive', 'negative'], '%s', %s) AS result"
                .formatted(args.provider(), args.conf());
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(Map.of(
                        "choice",
                        "positive",
                        "confidence",
                        1.0,
                        "probabilities",
                        Map.of("positive", 1.0, "negative", 0.0)));
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(Providers.class)
    void choicesAsMapWithCustomInstructions(ProviderArgs args) {
        final var conf = args.conf().replaceAll("}$", ", instructions: 'Route the ticket' }");
        final var query = """
                RETURN ai.text.classify(
                  'I was charged twice.', { billing: 'Payments', technical: 'Bugs' }, '%s', %s) AS result
                """.formatted(args.provider(), conf);
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(Map.of(
                        "choice",
                        "billing",
                        "confidence",
                        1.0,
                        "probabilities",
                        Map.of("billing", 1.0, "technical", 0.0)));
    }

    @Test
    void nullInputGivesNull() {
        final var query = "RETURN ai.text.classify(null, ['a', 'b'], 'openai', %s) AS result".formatted(CONF);
        final var rows = db.executeTransactionally(query, Map.of(), consume());
        assertThat(rows).hasSize(1);
        assertThat(rows.getFirst().get("result")).isNull();
    }

    @Test
    void emptyChoicesAreRejected() {
        assertRejected("RETURN ai.text.classify('Hi', [], 'openai', %s) AS result", "'choices' must not be empty");
        assertRejected("RETURN ai.text.classify('Hi', {}, 'openai', %s) AS result", "'choices' must not be empty");
    }

    @Test
    void duplicateChoicesAreRejected() {
        assertRejected("RETURN ai.text.classify('Hi', ['a', 'a'], 'openai', %s) AS result", "'choices' must be unique");
    }

    @Test
    void invalidChoicesAreRejected() {
        assertRejected(
                "RETURN ai.text.classify('Hi', 'a', 'openai', %s) AS result",
                "'choices' must be a MAP of choice to description, or a LIST");
        assertRejected("RETURN ai.text.classify('Hi', [1, 2], 'openai', %s) AS result", "'choices' must be a STRING");
        assertRejected(
                "RETURN ai.text.classify('Hi', { a: 1 }, 'openai', %s) AS result", "'choices'.a must be a STRING");
    }

    @Test
    void nonStringInstructionsAreRejected() {
        final var query = "RETURN ai.text.classify('Hi', ['a'], 'openai', { token: 't', model: 'm', instructions: 1 })"
                + " AS result";
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("'instructions' must be a STRING");
    }

    @Test
    void unknownProviderIsRejected() {
        final var query = "RETURN ai.text.classify('Hi', ['a'], 'nope', {}) AS result";
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Provider not supported: nope");
    }

    @Test
    void unmatchedRequestFails() {
        final var query = "RETURN ai.text.classify('Unknown', ['a'], 'openai', %s) AS result".formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.classify`");
    }

    private void assertRejected(String queryFormat, String message) {
        final var query = queryFormat.formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.classify`")
                .hasMessageContaining(message);
    }
}
