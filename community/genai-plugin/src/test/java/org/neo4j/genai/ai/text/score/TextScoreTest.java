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
package org.neo4j.genai.ai.text.score;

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
public class TextScoreTest implements GenAITestExtension {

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
                .usingFilesUnderClasspath("wiremock/score")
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
    void levelsAsListUseDefaultInstructions(ProviderArgs args) {
        final var query = "RETURN ai.text.score('Server is down!', ['Low', 'Medium', 'High'], '%s', %s) AS result"
                .formatted(args.provider(), args.conf());
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(Map.of(
                        "score",
                        0.47,
                        "confidence",
                        0.3,
                        "probabilities",
                        Map.of("Low", 0.55, "Medium", 0.43, "High", 0.02)));
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(Providers.class)
    void levelsWithDescriptionsAndCustomInstructions(ProviderArgs args) {
        final var conf = args.conf().replaceAll("}$", ", instructions: 'How severe is the issue?' }");
        final var query = """
                RETURN ai.text.score(
                  'Server is down!', [{ Low: 'Cosmetic' }, { High: 'Outage' }], '%s', %s) AS result
                """.formatted(args.provider(), conf);
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(Map.of("score", 1.0, "confidence", 1.0, "probabilities", Map.of("Low", 0.0, "High", 1.0)));
    }

    @Test
    void nullInputGivesNull() {
        final var query = "RETURN ai.text.score(null, ['a', 'b'], 'openai', %s) AS result".formatted(CONF);
        final var rows = db.executeTransactionally(query, Map.of(), consume());
        assertThat(rows).hasSize(1);
        assertThat(rows.getFirst().get("result")).isNull();
    }

    @Test
    void emptyLevelsAreRejected() {
        assertRejected("RETURN ai.text.score('Hi', [], 'openai', %s) AS result", "'levels' must not be empty");
    }

    @Test
    void duplicateLevelsAreRejected() {
        assertRejected("RETURN ai.text.score('Hi', ['a', 'a'], 'openai', %s) AS result", "'levels' must be unique");
    }

    @Test
    void invalidLevelsAreRejected() {
        assertRejected(
                "RETURN ai.text.score('Hi', 'a', 'openai', %s) AS result",
                "'levels' must be a LIST of STRING, or of single entry MAPs of level to description");
        assertRejected(
                "RETURN ai.text.score('Hi', { a: 'x', b: 'y' }, 'openai', %s) AS result",
                "'levels' must be a LIST of STRING, or of single entry MAPs of level to description");
        assertRejected("RETURN ai.text.score('Hi', [1, 2], 'openai', %s) AS result", "'levels' must be a STRING");
        assertRejected("RETURN ai.text.score('Hi', [{ a: 1 }], 'openai', %s) AS result", "'levels'.a must be a STRING");
        assertRejected(
                "RETURN ai.text.score('Hi', [{ a: 'x', b: 'y' }], 'openai', %s) AS result",
                "'levels' must only have MAPs with a single entry of level to description");
        assertRejected("RETURN ai.text.score('Hi', [{}], 'openai', %s) AS result", "single entry");
        assertRejected(
                "RETURN ai.text.score('Hi', ['a', { a: 'x' }], 'openai', %s) AS result", "'levels' must be unique");
    }

    @Test
    void nonStringInstructionsAreRejected() {
        final var query = "RETURN ai.text.score('Hi', ['a'], 'openai', { token: 't', model: 'm', instructions: 1 })"
                + " AS result";
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("'instructions' must be a STRING");
    }

    @Test
    void unknownProviderIsRejected() {
        final var query = "RETURN ai.text.score('Hi', ['a'], 'nope', {}) AS result";
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Provider not supported: nope");
    }

    @Test
    void unmatchedRequestFails() {
        final var query = "RETURN ai.text.score('Unknown', ['a'], 'openai', %s) AS result".formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.score`");
    }

    private void assertRejected(String queryFormat, String message) {
        final var query = queryFormat.formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.score`")
                .hasMessageContaining(message);
    }
}
