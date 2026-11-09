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
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.genai.ai.ProviderArgs;
import org.neo4j.genai.ai.ProviderArguments;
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
public class TextDecideTest implements GenAITestExtension {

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
                .usingFilesUnderClasspath("wiremock/decide")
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

    @Test
    void providersProcedure() {
        final var rows = db.executeTransactionally(
                "CALL ai.text.decide.providers()", Map.of(), r -> r.stream().toList());
        assertThat(rows)
                .containsExactlyInAnyOrder(
                        providerRow("OpenAI"),
                        Map.of(
                                "name",
                                "Azure-OpenAI",
                                "requiredConfigType",
                                """
                                {
                                  token :: STRING NOT NULL,
                                  resource :: STRING NOT NULL,
                                  model :: STRING NOT NULL
                                }""",
                                "optionalConfigType",
                                "{\n  \n}",
                                "defaultConfig",
                                Map.of()),
                        providerRow("Typesafe"),
                        Map.of(
                                "name",
                                "Bedrock",
                                "requiredConfigType",
                                """
                                {
                                  accessKeyId :: STRING NOT NULL,
                                  secretAccessKey :: STRING NOT NULL,
                                  region :: STRING NOT NULL,
                                  model :: STRING NOT NULL
                                }""",
                                "optionalConfigType",
                                "{\n  vendorOptions :: MAP NOT NULL\n}",
                                "defaultConfig",
                                Map.of("vendorOptions", Map.of())),
                        Map.of(
                                "name",
                                "VertexAI",
                                "requiredConfigType",
                                """
                                {
                                  model :: STRING NOT NULL,
                                  project :: STRING NOT NULL,
                                  region :: STRING NOT NULL
                                }""",
                                "optionalConfigType",
                                """
                                {
                                  token :: STRING,
                                  apiKey :: STRING,
                                  publisher :: STRING NOT NULL,
                                  vendorOptions :: MAP NOT NULL
                                }""",
                                "defaultConfig",
                                Map.of("publisher", "google", "vendorOptions", Map.of())));
    }

    private static Map<String, Object> providerRow(String name) {
        return Map.of(
                "name", name, "requiredConfigType", """
                {
                  token :: STRING NOT NULL,
                  model :: STRING NOT NULL
                }""", "optionalConfigType", "{\n  \n}", "defaultConfig", Map.of());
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

    static class Providers implements ProviderArguments {
        @Override
        public Stream<ProviderArgs> providers() {
            return DecideProviders.all();
        }
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(Providers.class)
    void allQuestionTypes(ProviderArgs args) {
        final var query = """
                WITH %s AS conf, {
                  department: {
                    type: 'choice',
                    instructions: 'Which department should handle this?',
                    choices: { billing: 'Payments and refunds', technical: 'Bugs and outages' }
                  },
                  is_urgent: { type: 'predicate', instructions: 'Is the user expressing urgency?' },
                  severity: {
                    type: 'score',
                    instructions: 'How severe is the issue?',
                    levels: ['Low', 'Medium', 'High']
                  }
                } AS questions
                RETURN ai.text.decide('I was charged twice for my order.', questions, '%s', conf) AS result
                """.formatted(args.conf(), args.provider());
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(Map.of(
                        "department",
                        Map.of(
                                "type",
                                "choice",
                                "choice",
                                "billing",
                                "confidence",
                                1.0,
                                "probabilities",
                                Map.of("billing", 1.0, "technical", 0.0)),
                        "is_urgent",
                        Map.of("type", "predicate", "probability", 0.09),
                        "severity",
                        Map.of(
                                "type",
                                "score",
                                "score",
                                1.01,
                                "confidence",
                                0.97,
                                "probabilities",
                                Map.of("Low", 0.01, "Medium", 0.97, "High", 0.02))));
    }

    private static String withOption(String conf, String option) {
        return conf.substring(0, conf.lastIndexOf('}')) + ", " + option + " }";
    }

    static Stream<ProviderArgs> structuredProviders() {
        return Stream.of(
                new ProviderArgs("bedrock", DecideProviders.BEDROCK_CONF),
                new ProviderArgs("vertexai", DecideProviders.VERTEX_CONF));
    }

    static Stream<ProviderArgs> structuredProvidersWithVendorOptions() {
        return Stream.of(
                new ProviderArgs(
                        "bedrock",
                        withOption(
                                DecideProviders.BEDROCK_CONF, "vendorOptions: { inferenceConfig: { maxTokens: 77 } }")),
                new ProviderArgs(
                        "vertexai", withOption(DecideProviders.VERTEX_CONF, "vendorOptions: { maxOutputTokens: 77 }")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("structuredProvidersWithVendorOptions")
    void vendorOptionsAreSent(ProviderArgs args) {
        final var query = """
                WITH %s AS conf,
                { answer: { type: 'choice', instructions: 'Which one?', choices: ['a', 'b'] } } AS questions
                RETURN ai.text.decide('Vendor options.', questions, '%s', conf) AS result
                """.formatted(args.conf(), args.provider());
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .extracting("answer")
                .extracting("choice")
                .isEqualTo("b");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("structuredProviders")
    void chatHistoryIsIgnored(ProviderArgs args) {
        // The mapping matches on the first message being the input, which a chat history would precede
        final var history = args.provider().equals("bedrock")
                ? "[{ role: 'user', content: [{ text: 'Earlier.' }] }]"
                : "[{ role: 'user', parts: [{ text: 'Earlier.' }] }]";
        final var query = """
                WITH %s AS conf,
                { answer: { type: 'choice', instructions: 'Which one?', choices: ['a', 'b'] } } AS questions
                RETURN ai.text.decide('Pick one.', questions, '%s', conf) AS result
                """.formatted(withOption(args.conf(), "chatHistory: " + history), args.provider());
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .extracting("answer")
                .extracting("choice")
                .isEqualTo("b");
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(
            strings = {
                "{ token: 't', apiKey: 'k', model: 'gemini-3', region: 'smaland', project: 'astrid' }",
                "{ model: 'gemini-3', region: 'smaland', project: 'astrid' }"
            })
    void vertexNeedsExactlyOneOfTokenAndApiKey(String conf) {
        final var query = """
                WITH { q: { type: 'predicate', instructions: 'Is it?' } } AS questions
                RETURN ai.text.decide('Hello!', questions, 'vertexai', %s) AS result
                """.formatted(conf);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.decide`")
                .hasMessageContaining("apiKey");
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(Providers.class)
    void choicesAsList(ProviderArgs args) {
        final var query = """
                WITH %s AS conf,
                { answer: { type: 'choice', instructions: 'Which one?', choices: ['a', 'b'] } } AS questions
                RETURN ai.text.decide('Pick one.', questions, '%s', conf) AS result
                """.formatted(args.conf(), args.provider());
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(Map.of(
                        "answer",
                        Map.of(
                                "type",
                                "choice",
                                "choice",
                                "b",
                                "confidence",
                                0.75,
                                "probabilities",
                                Map.of("a", 0.25, "b", 0.75))));
    }

    @Test
    void emptyQuestionsGiveEmptyMap() {
        final var query = "RETURN ai.text.decide('Hello!', {}, 'openai', %s) AS result".formatted(CONF);
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(Map.of());
    }

    @Test
    void nullInputGivesNull() {
        final var query = """
                WITH { q: { type: 'predicate', instructions: 'Is it?' } } AS questions
                RETURN ai.text.decide(null, questions, 'openai', %s) AS result
                """.formatted(CONF);
        final var rows = db.executeTransactionally(query, Map.of(), consume());
        assertThat(rows).hasSize(1);
        assertThat(rows.getFirst().get("result")).isNull();
    }

    @Test
    void invalidQuestionIsRejected() {
        final var query = """
                WITH { q: { type: 'essay', instructions: 'Is it?' } } AS questions
                RETURN ai.text.decide('Hello!', questions, 'openai', %s) AS result
                """.formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.decide`")
                .hasMessageContaining("unknown type 'essay'");
    }

    @Test
    void duplicateLevelsAreRejected() {
        final var query = """
                WITH { q: { type: 'score', instructions: 'How?', levels: ['Low', 'Low'] } } AS questions
                RETURN ai.text.decide('Hello!', questions, 'openai', %s) AS result
                """.formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("'q'.levels must be unique");
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(Providers.class)
    void scoreLevelsWithDescriptions(ProviderArgs args) {
        final var query = """
                WITH { severity: {
                  type: 'score',
                  instructions: 'How severe is the issue?',
                  levels: [{ Low: 'Cosmetic' }, 'Medium', { High: 'Outage' }]
                } } AS questions
                RETURN ai.text.decide('Server is down!', questions, '%s', %s) AS result
                """.formatted(args.provider(), args.conf());
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(Map.of(
                        "severity",
                        Map.of(
                                "type",
                                "score",
                                "score",
                                2.0,
                                "confidence",
                                1.0,
                                "probabilities",
                                Map.of("Low", 0.0, "Medium", 0.0, "High", 1.0))));
    }

    @Test
    void invalidScoreLevelsAreRejected() {
        assertLevelsRejected(
                "{ Low: 'Cosmetic', High: 'Outage' }", "'q'.levels must be a LIST of STRING, or of single");
        assertLevelsRejected("[{ Low: 'Cosmetic', High: 'Outage' }]", "'q'.levels must only have MAPs with a single");
        assertLevelsRejected("[{ Low: 1 }]", "'q'.levels.Low must be a STRING");
        assertLevelsRejected("['Low', { Low: 'Cosmetic' }]", "'q'.levels must be unique");
    }

    private void assertLevelsRejected(String levels, String message) {
        final var query = """
                WITH { q: { type: 'score', instructions: 'How?', levels: %s } } AS questions
                RETURN ai.text.decide('Hello!', questions, 'openai', %s) AS result
                """.formatted(levels, CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.decide`")
                .hasMessageContaining(message);
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(CriteriaProviders.class)
    void predicateWithCriteria(ProviderArgs args) {
        final var query = """
                WITH { is_urgent: {
                  type: 'predicate',
                  instructions: 'Is the user expressing urgency?',
                  criteria: { true: 'The user needs help right away.', false: 'The user is not in a hurry.' }
                } } AS questions
                RETURN ai.text.decide('Help, the server is down!', questions, '%s', %s) AS result
                """.formatted(args.provider(), args.conf());
        assertThat(db.executeTransactionally(query, Map.of(), consume()))
                .singleElement(resultMap())
                .extracting("result")
                .isEqualTo(Map.of("is_urgent", Map.of("type", "predicate", "probability", 0.97)));
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(NoCriteriaProviders.class)
    void predicateCriteriaAreRejected(ProviderArgs args) {
        final var query = """
                WITH { is_urgent: {
                  type: 'predicate',
                  instructions: 'Is the user expressing urgency?',
                  criteria: { true: 'The user needs help right away.' }
                } } AS questions
                RETURN ai.text.decide('Help, the server is down!', questions, '%s', %s) AS result
                """.formatted(args.provider(), args.conf());
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.decide`")
                .message()
                .containsIgnoringCase(args.provider() + " does not support 'criteria'");
    }

    @Test
    void invalidPredicateCriteriaAreRejected() {
        final var query = """
                WITH { q: { type: 'predicate', instructions: 'Is it?', criteria: { maybe: 'x' } } } AS questions
                RETURN ai.text.decide('Hello!', questions, 'openai', %s) AS result
                """.formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("'q'.criteria has unknown key 'maybe'");
    }

    @Test
    void unknownProviderIsRejected() {
        final var query = """
                WITH { q: { type: 'predicate', instructions: 'Is it?' } } AS questions
                RETURN ai.text.decide('Hello!', questions, 'nope', {}) AS result
                """;
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Provider not supported: nope");
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(Providers.class)
    void missingAnswerIsRejected(ProviderArgs args) {
        final var query = """
                WITH { q: { type: 'predicate', instructions: 'Is it?' } } AS questions
                RETURN ai.text.decide('NO ANSWERS', questions, '%s', %s) AS result
                """.formatted(args.provider(), args.conf());
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("has no answer for question 'q'");
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(Providers.class)
    void answerOfWrongTypeIsRejected(ProviderArgs args) {
        final var query = """
                WITH { q: { type: 'predicate', instructions: 'Is it?' } } AS questions
                RETURN ai.text.decide('WRONG TYPE', questions, '%s', %s) AS result
                """.formatted(args.provider(), args.conf());
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("The response from")
                .hasMessageContaining("for question 'q'");
    }

    @Test
    void extraAnswerIsRejected() {
        final var query = """
                WITH { q: { type: 'predicate', instructions: 'Is it?' } } AS questions
                RETURN ai.text.decide('EXTRA ANSWER', questions, 'openai', %s) AS result
                """.formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("answer for unknown question 'other'");
    }

    @Test
    void duplicateAnswerIsRejected() {
        final var query = """
                WITH { q: { type: 'predicate', instructions: 'Is it?' } } AS questions
                RETURN ai.text.decide('DUPLICATE ANSWER', questions, 'openai', %s) AS result
                """.formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("more than one answer for 'q'");
    }

    @ParameterizedTest(name = "{0}")
    @ArgumentsSource(CriteriaProviders.class)
    void predicateTypeAliasesAreAccepted(ProviderArgs args) {
        for (final var type : new String[] {"noul", "boolean", "PREDICATE"}) {
            final var query = """
                    WITH { is_urgent: {
                      type: '%s',
                      instructions: 'Is the user expressing urgency?',
                      criteria: { true: 'The user needs help right away.', false: 'The user is not in a hurry.' }
                    } } AS questions
                    RETURN ai.text.decide('Help, the server is down!', questions, '%s', %s) AS result
                    """.formatted(type, args.provider(), args.conf());
            assertThat(db.executeTransactionally(query, Map.of(), consume()))
                    .singleElement(resultMap())
                    .extracting("result")
                    .isEqualTo(Map.of("is_urgent", Map.of("type", "predicate", "probability", 0.97)));
        }
    }

    @Test
    void questionThatIsNotAMapIsRejected() {
        final var query = "RETURN ai.text.decide('Hello!', { q: 'Is it?' }, 'openai', %s) AS result".formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Question 'q' must be a MAP");
    }

    @Test
    void nullQuestionsAreRejected() {
        final var query = "RETURN ai.text.decide('Hello!', null, 'openai', %s) AS result".formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("'questions' must not be null");
    }

    @Test
    void emptyQuestionsWithUnknownProviderIsRejected() {
        final var query = "RETURN ai.text.decide('Hello!', {}, 'nope', {}) AS result";
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Provider not supported: nope");
    }

    @Test
    void unmatchedRequestFails() {
        final var query = """
                WITH { q: { type: 'predicate', instructions: 'Is it?' } } AS questions
                RETURN ai.text.decide('Unknown', questions, 'openai', %s) AS result
                """.formatted(CONF);
        assertThatThrownBy(() -> db.executeTransactionally(query, Map.of(), consume()))
                .isExactlyInstanceOf(QueryExecutionException.class)
                .hasMessageContaining("Failed to invoke function `ai.text.decide`");
    }
}
