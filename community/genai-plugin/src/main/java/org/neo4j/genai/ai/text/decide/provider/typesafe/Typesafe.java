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
package org.neo4j.genai.ai.text.decide.provider.typesafe;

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
public class Typesafe implements TextDecide.Provider {
    private static final String DEFAULT_BASE_URL = "https://api.typesafe.ai/v1";
    private static final String DEFAULT_API_PATH = "/systemone";
    private final URI endpoint;

    public Typesafe() {
        this(DEFAULT_BASE_URL);
    }

    @VisibleForTesting
    public Typesafe(String baseUrl) {
        this.endpoint = URI.create(baseUrl + DEFAULT_API_PATH);
    }

    public static class Parameters {
        public String token;
        public String model;
    }

    @Override
    public String name() {
        return "Typesafe";
    }

    @Override
    public Class<Parameters> paramType() {
        return Parameters.class;
    }

    @Override
    public TextDecide.Provider.Implementation configure(
            HttpService httpService, MapValue conf, GenAIConfig genAIConfig) {
        return new Implementation(name(), endpoint, httpService, parse(Parameters.class, conf));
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
            payload.put("state", input);
            final var requestQuestions = new LinkedHashMap<String, Object>();
            for (final var question : questions) {
                requestQuestions.put(question.name(), toRequest(question));
            }
            payload.put("questions", requestQuestions);
            return payload;
        }

        @VisibleForTesting
        static Map<String, Object> toRequest(Question question) {
            final var request = new LinkedHashMap<String, Object>();
            switch (question) {
                case Question.Predicate predicate -> {
                    request.put("type", "noul");
                    final var criteria = criteria(predicate);
                    if (!criteria.isEmpty()) request.put("criteria", criteria);
                }
                case Question.Choice choice -> {
                    request.put("type", "choice");
                    // A criterion needs a description, so a choice without one is described by its own value
                    final var criteria = new LinkedHashMap<String, String>();
                    choice.choices()
                            .forEach((value, description) ->
                                    criteria.put(value, description == null ? value : description));
                    request.put("criteria", criteria);
                }
                case Question.Score score -> {
                    request.put("type", "score");
                    request.put("criteria", criteria(score));
                }
            }
            request.put("instructions", question.instructions());
            return request;
        }

        private static Map<String, Object> criteria(Question.Predicate predicate) {
            final var criteria = new LinkedHashMap<String, Object>();
            if (predicate.whenTrue() != null) criteria.put("true", predicate.whenTrue());
            if (predicate.whenFalse() != null) criteria.put("false", predicate.whenFalse());
            return criteria;
        }

        /** A criterion is a plain string, so a level with a description is described as "level: description". */
        private static List<String> criteria(Question.Score score) {
            return score.levels().entrySet().stream()
                    .map(level -> level.getValue() == null ? level.getKey() : level.getKey() + ": " + level.getValue())
                    .toList();
        }

        private List<Answer> parseResponse(InputStream stream, List<Question> questions) {
            final var answers = JsonUtils.getExpectedFrom(name, JsonUtils.readTree(stream), "answers");
            if (!answers.isObject()) {
                throw new MalformedGenAIResponseException("Expected 'answers' to be an object");
            }
            final var result = new ArrayList<Answer>(questions.size());
            for (final var question : questions) {
                final var answer = answers.get(question.name());
                if (answer == null) {
                    throw new MalformedGenAIResponseException(
                            "The response from %s has no answer for question '%s'".formatted(name, question.name()));
                }
                result.add(parseAnswer(question, answer));
            }
            return result;
        }

        private Answer parseAnswer(Question question, JsonNode answer) {
            final var questionName = question.name();
            final var type = JsonUtils.getExpectedFrom(name, answer, "type").asText();
            final var expectedType =
                    switch (question) {
                        case Question.Predicate ignored -> "noul";
                        case Question.Choice ignored -> "choice";
                        case Question.Score ignored -> "score";
                    };
            if (!expectedType.equals(type)) {
                throw new MalformedGenAIResponseException(
                        "The response from %s has an answer of type '%s' for question '%s', expected '%s'"
                                .formatted(name, type, questionName, expectedType));
            }
            return switch (type) {
                case "noul" -> new Answer.PredicateAnswer(questionName, number(answer, "noul"));
                case "choice" ->
                    new Answer.ChoiceAnswer(
                            questionName,
                            JsonUtils.getExpectedFrom(name, answer, "choice").asText(),
                            number(answer, "confidence"),
                            probabilities(answer, null, question));
                case "score" -> {
                    final var legend = JsonUtils.getExpectedFrom(name, answer, "legend");
                    yield new Answer.ScoreAnswer(
                            questionName,
                            number(answer, "score"),
                            number(answer, "confidence"),
                            probabilities(answer, legend, question));
                }
                default ->
                    throw new MalformedGenAIResponseException(
                            "The response from %s has an answer of unknown type '%s'".formatted(name, type));
            };
        }

        private double number(JsonNode node, String property) {
            final var value = JsonUtils.getExpectedFrom(name, node, property);
            if (!value.isNumber()) {
                throw new MalformedGenAIResponseException("Expected '%s' to be a number".formatted(property));
            }
            return value.asDouble();
        }

        /** Probabilities keyed by name, or by the level of the legend entry of the index if a legend is given. */
        private SequencedMap<String, Double> probabilities(JsonNode answer, JsonNode legend, Question question) {
            final var probabilities = JsonUtils.getExpectedFrom(name, answer, "probabilities");
            if (!probabilities.isObject()) {
                throw new MalformedGenAIResponseException("Expected 'probabilities' to be an object");
            }
            final var result = new LinkedHashMap<String, Double>();
            probabilities.properties().forEach(entry -> {
                if (!entry.getValue().isNumber()) {
                    throw new MalformedGenAIResponseException(
                            "Expected the probability of '%s' to be a number".formatted(entry.getKey()));
                }
                final var key =
                        legend == null ? entry.getKey() : level(legend, entry.getKey(), (Question.Score) question);
                result.put(key, entry.getValue().asDouble());
            });
            return result;
        }

        private String level(JsonNode legend, String index, Question.Score score) {
            final var label = legend.get(index);
            if (label == null) {
                throw new MalformedGenAIResponseException(
                        "The legend in the response from %s has no label for index %s".formatted(name, index));
            }
            // The legend holds the criteria we sent, which include the description
            final var levels = List.copyOf(score.levels().keySet());
            final var position = criteria(score).indexOf(label.asText());
            return position < 0 ? label.asText() : levels.get(position);
        }
    }
}
