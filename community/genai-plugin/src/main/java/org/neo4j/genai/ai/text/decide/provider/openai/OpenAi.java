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
package org.neo4j.genai.ai.text.decide.provider.openai;

import static org.neo4j.genai.util.Parameters.parse;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.genai.GenAIConfig;
import org.neo4j.genai.ai.provider.openai.OpenAiRequestSupport;
import org.neo4j.genai.ai.text.decide.Answer;
import org.neo4j.genai.ai.text.decide.Question;
import org.neo4j.genai.ai.text.decide.TextDecide;
import org.neo4j.genai.util.HttpService;
import org.neo4j.genai.util.JsonUtils;
import org.neo4j.genai.util.MalformedGenAIResponseException;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.values.virtual.MapValue;

@ServiceProvider
public class OpenAi implements TextDecide.Provider {
    private static final String DEFAULT_BASE_URL = "https://api.openai.com/v1";
    private static final String DEFAULT_API_PATH = "/decisions";
    private final URI endpoint;

    public OpenAi() {
        this(DEFAULT_BASE_URL);
    }

    @VisibleForTesting
    public OpenAi(String baseUrl) {
        this.endpoint = URI.create(baseUrl + DEFAULT_API_PATH);
    }

    public static class Parameters {
        public String token;
        public String model;
    }

    @Override
    public String name() {
        return "OpenAI";
    }

    @Override
    public Class<Parameters> paramType() {
        return Parameters.class;
    }

    @Override
    public TextDecide.Provider.Implementation configure(
            HttpService httpService, MapValue conf, GenAIConfig genAIConfig) {
        // We create the URI already with the base url (or with a testing one which we don't want to override here).
        String baseUrl = genAIConfig == null ? null : genAIConfig.getStringProperty(GenAIConfig.GENAI_OPENAI_BASE_URL);
        var newEndpoint =
                baseUrl == null || baseUrl.equals(DEFAULT_BASE_URL) ? endpoint : URI.create(baseUrl + DEFAULT_API_PATH);

        return new Implementation(name(), newEndpoint, httpService, parse(Parameters.class, conf));
    }

    record Implementation(String name, URI endpoint, HttpService httpService, Parameters params)
            implements TextDecide.Provider.Implementation, OpenAiRequestSupport {

        @Override
        public String[] authHeader() {
            return new String[] {"Authorization", "Bearer " + params.token};
        }

        @Override
        public List<Answer> decide(String input, List<Question> questions) {
            return postJson(payload(input, questions), stream -> parseResponse(stream, questions));
        }

        private Map<String, Object> payload(String input, List<Question> questions) {
            final var payload = new LinkedHashMap<String, Object>();
            payload.put("model", params.model);
            payload.put("input", input);
            payload.put(
                    "questions",
                    questions.stream().map(Implementation::toRequest).toList());
            return payload;
        }

        @VisibleForTesting
        static Map<String, Object> toRequest(Question question) {
            final var request = new LinkedHashMap<String, Object>();
            request.put("name", question.name());
            request.put("instructions", question.instructions());
            switch (question) {
                case Question.Predicate predicate -> {
                    request.put("type", "predicate");
                    if (predicate.whenTrue() != null || predicate.whenFalse() != null) {
                        throw new IllegalArgumentException("OpenAI does not support 'criteria'");
                    }
                }
                case Question.Choice choice -> {
                    request.put("type", "choice");
                    final var choices = new ArrayList<Map<String, Object>>();
                    choice.choices().forEach((value, description) -> {
                        final var entry = new LinkedHashMap<String, Object>();
                        entry.put("value", value);
                        if (description != null) {
                            entry.put("description", description);
                        }
                        choices.add(entry);
                    });
                    request.put("choices", choices);
                }
                case Question.Score score -> {
                    request.put("type", "score");
                    final var levels = new ArrayList<Map<String, Object>>();
                    score.levels().forEach((label, description) -> {
                        final var entry = new LinkedHashMap<String, Object>();
                        entry.put("label", label);
                        if (description != null) {
                            entry.put("description", description);
                        }
                        levels.add(entry);
                    });
                    request.put("levels", levels);
                }
            }
            return request;
        }

        private List<Answer> parseResponse(InputStream stream, List<Question> questions) {
            final var answers = JsonUtils.getExpectedFrom(name, JsonUtils.readTree(stream), "answers");
            if (!answers.isArray()) {
                throw new MalformedGenAIResponseException("Expected 'answers' to be an array");
            }
            final var byName = new LinkedHashMap<String, Answer>();
            for (final var node : answers) {
                final var answer = parseAnswer(node);
                if (byName.put(answer.name(), answer) != null) {
                    throw new MalformedGenAIResponseException(
                            "The response from %s has more than one answer for '%s'".formatted(name, answer.name()));
                }
            }
            final var result = new ArrayList<Answer>(questions.size());
            for (final var question : questions) {
                final var answer = byName.remove(question.name());
                if (answer == null) {
                    throw new MalformedGenAIResponseException(
                            "The response from %s has no answer for question '%s'".formatted(name, question.name()));
                }
                final var matches =
                        switch (question) {
                            case Question.Predicate ignored -> answer instanceof Answer.PredicateAnswer;
                            case Question.Choice ignored -> answer instanceof Answer.ChoiceAnswer;
                            case Question.Score ignored -> answer instanceof Answer.ScoreAnswer;
                        };
                if (!matches) {
                    throw new MalformedGenAIResponseException(
                            "The response from %s has an answer of the wrong type for question '%s'"
                                    .formatted(name, question.name()));
                }
                result.add(answer);
            }
            if (!byName.isEmpty()) {
                throw new MalformedGenAIResponseException("The response from %s has an answer for unknown question '%s'"
                        .formatted(name, byName.keySet().iterator().next()));
            }
            return result;
        }

        private Answer parseAnswer(JsonNode answer) {
            final var name =
                    JsonUtils.getExpectedFrom(this.name, answer, "name").asText();
            final var type =
                    JsonUtils.getExpectedFrom(this.name, answer, "type").asText();
            return switch (type) {
                case "predicate" -> new Answer.PredicateAnswer(name, number(answer, "probability"));
                case "choice" ->
                    new Answer.ChoiceAnswer(
                            name,
                            JsonUtils.getExpectedFrom(this.name, answer, "choice")
                                    .asText(),
                            number(answer, "confidence"),
                            probabilities(answer, "value", "choice"));
                case "score" ->
                    new Answer.ScoreAnswer(
                            name,
                            number(answer, "score"),
                            number(answer, "confidence"),
                            probabilities(answer, "label"));
                default ->
                    throw new MalformedGenAIResponseException(
                            "The response from %s has an answer of unknown type '%s'".formatted(this.name, type));
            };
        }

        private double number(JsonNode answer, String property) {
            final var node = JsonUtils.getExpectedFrom(name, answer, property);
            if (!node.isNumber()) {
                throw new MalformedGenAIResponseException("Expected '%s' to be a number".formatted(property));
            }
            return node.asDouble();
        }

        /** Probabilities keyed by the first of {@code keys} present in each entry. */
        private SequencedMap<String, Double> probabilities(JsonNode answer, String... keys) {
            final var entries = JsonUtils.getExpectedFrom(name, answer, "probabilities");
            if (!entries.isArray()) {
                throw new MalformedGenAIResponseException("Expected 'probabilities' to be an array");
            }
            final var result = new LinkedHashMap<String, Double>();
            for (final var entry : entries) {
                JsonNode key = null;
                for (final var candidate : keys) {
                    key = entry.get(candidate);
                    if (key != null) break;
                }
                if (key == null) {
                    throw new MalformedGenAIResponseException(
                            "Expected each probability to have one of: " + String.join(", ", keys));
                }
                result.put(key.asText(), number(entry, "probability"));
            }
            return result;
        }
    }
}
