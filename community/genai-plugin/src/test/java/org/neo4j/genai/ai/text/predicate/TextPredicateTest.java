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

import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.tomakehurst.wiremock.WireMockServer;
import java.io.IOException;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ArgumentsSource;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.genai.ai.ProviderArgs;
import org.neo4j.genai.ai.ProviderArguments;
import org.neo4j.genai.ai.text.decide.DecideProviders;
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
public class TextPredicateTest implements GenAITestExtension {

    private static final String CONF = "{ token: 'dummy-openai-token', model: 'gpt-6-luna' }";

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
                .usingFilesUnderClasspath("wiremock/predicate")
                .http2PlainDisabled(true));
        this.wireMock.start();
        builder.addExtension(DecideProviders.extension(this.wireMock.baseUrl()));
        builder.setConfig(GraphDatabaseSettings.default_language, GraphDatabaseSettings.CypherVersion.Cypher25);
    }

    @BeforeEach
    void setup() {
        DecideProviders.useWireMockForAzure(this.wireMock.baseUrl());
    }

    @AfterAll
    void stopWireMock() {
        if (this.wireMock != null) this.wireMock.stop();
    }

    static class Providers implements ProviderArguments {
        @Override
        public Stream<ProviderArgs> providers() {
            return DecideProviders.all();
        }
    }

    static class CriteriaProviders implements ProviderArguments {
        @Override
        public Stream<ProviderArgs> providers() {
            return DecideProviders.supportingCriteria();
        }
    }

    static class NoCriteriaProviders implements ProviderArguments {
        @Override
        public Stream<ProviderArgs> providers() {
            return DecideProviders.notSupportingCriteria();
        }
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(Providers.class)
    void predicateWithoutCriteria(ProviderArgs args) {
        final var query = """
                RETURN ai.text.predicate(
                  'Help, the server is down!', 'Is the user expressing urgency?', '%s', %s) AS result
                """.formatted(args.provider(), args.conf());
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(0.97);
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(CriteriaProviders.class)
    void predicateWithCriteria(ProviderArgs args) {
        final var conf = args.conf()
                .replaceAll(
                        "}$",
                        ", criteria: { true: 'The user needs help right away.', false: 'The user is not in a hurry.' }}");
        final var query = """
                RETURN ai.text.predicate(
                  'Help, the server is down!', 'Is the user expressing urgency?', '%s', %s) AS result
                """.formatted(args.provider(), conf);
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(0.97);
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(NoCriteriaProviders.class)
    void criteriaAreRejected(ProviderArgs args) {
        final var conf = args.conf().replaceAll("}$", ", criteria: { true: 'The user needs help right away.' }}");
        final var query = """
                RETURN ai.text.predicate(
                  'Help, the server is down!', 'Is the user expressing urgency?', '%s', %s) AS result
                """.formatted(args.provider(), conf);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.predicate`")
                .message()
                .containsIgnoringCase(args.provider() + " does not support 'criteria'");
    }

    @Test
    void nullInputGivesNull() {
        final var query = "RETURN ai.text.predicate(null, 'Is it?', 'openai', %s) AS result".formatted(CONF);
        final var rows = db.executeTransactionally(query, Map.of(), consume());
        assertThat(rows).hasSize(1);
        assertThat(rows.getFirst().get("result")).isNull();
    }

    @Test
    void invalidCriteriaAreRejected() {
        assertRejected("'a'", "'criteria' must be a MAP");
        assertRejected("{ maybe: 'x' }", "'criteria' has unknown key 'maybe', expected 'true' or 'false'");
        assertRejected("{ true: 1 }", "'criteria'.true must be a STRING");
        assertRejected("{ false: 1 }", "'criteria'.false must be a STRING");
    }

    @Test
    void nullConditionIsRejected() {
        final var query = "RETURN ai.text.predicate('Hi', null, 'openai', %s) AS result".formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("'condition' must not be null");
    }

    @Test
    void unknownProviderIsRejected() {
        final var query = "RETURN ai.text.predicate('Hi', 'Is it?', 'nope', {}) AS result";
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Provider not supported: nope");
    }

    @Test
    void unmatchedRequestFails() {
        final var query = "RETURN ai.text.predicate('Unknown', 'Is it?', 'openai', %s) AS result".formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.predicate`");
    }

    private void assertRejected(String criteria, String message) {
        final var query =
                "RETURN ai.text.predicate('Hi', 'Is it?', 'openai', { token: 't', model: 'm', criteria: %s }) AS result"
                        .formatted(criteria);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.predicate`")
                .hasMessageContaining(message);
    }
}
