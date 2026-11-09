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

import static java.util.Objects.requireNonNull;

import java.util.List;
import org.neo4j.genai.GenAIConfig;
import org.neo4j.genai.ai.text.decide.Answer;
import org.neo4j.genai.ai.text.decide.Question;
import org.neo4j.genai.ai.text.decide.TextDecide;
import org.neo4j.kernel.api.QueryLanguage;
import org.neo4j.kernel.api.procedure.QueryLanguageScope;
import org.neo4j.procedure.Context;
import org.neo4j.procedure.Description;
import org.neo4j.procedure.Name;
import org.neo4j.procedure.NotThreadSafe;
import org.neo4j.procedure.Sensitive;
import org.neo4j.procedure.UserFunction;
import org.neo4j.values.virtual.MapValue;

/** A specialisation of the predicate question of {@code ai.text.decide}. */
public class TextPredicate {
    private static final String QUESTION_NAME = "predicate";

    private static final String PROVIDER_DESC =
            "The identifier of the provider: 'Azure-OpenAI', 'Bedrock', 'OpenAI', 'Typesafe', 'VertexAI'.";
    private static final String CONF_DESC =
            "Provider specific configuration, use `CALL ai.text.decide.providers()` to find the configuration needed for each provider. You can describe what true and false mean by adding `criteria` with a map of optional `true` and `false` STRING descriptions.";

    @Context
    public TextDecide.Providers providers;

    @Context
    public GenAIConfig genAIConfig;

    @NotThreadSafe
    @UserFunction(name = "ai.text.predicate")
    @QueryLanguageScope(scope = {QueryLanguage.CYPHER_25})
    @Description("Evaluate a condition about the input, giving the probability that it is true.")
    public Double predicate(
            @Name(value = "input", description = "The text to evaluate the condition about.") String input,
            @Name(value = "condition", description = "The condition to evaluate, as a yes/no question or statement.")
                    String condition,
            @Name(value = "provider", description = PROVIDER_DESC) String providerName,
            @Sensitive @Name(value = "configuration", defaultValue = "{}", description = CONF_DESC)
                    MapValue configuration) {
        requireNonNull(condition, "'condition' must not be null");
        requireNonNull(providerName, "'provider' must not be null");
        requireNonNull(configuration, "'configuration' must not be null");
        final var criteria = Question.parseCriteria("'criteria'", configuration.get("criteria"));
        final var question = new Question.Predicate(QUESTION_NAME, condition, criteria[0], criteria[1]);
        final var provider = providers.configure(providerName, configuration, genAIConfig);
        if (input == null) {
            return null;
        }
        final var answer = provider.decide(input, List.of(question)).stream()
                .filter(a -> a.name().equals(QUESTION_NAME))
                .findFirst()
                .orElseThrow();
        if (!(answer instanceof Answer.PredicateAnswer predicate)) {
            throw new IllegalStateException("Expected a predicate answer but got " + answer);
        }
        return predicate.probability();
    }
}
