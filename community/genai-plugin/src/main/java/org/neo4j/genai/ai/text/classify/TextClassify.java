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

import static java.util.Objects.requireNonNull;

import java.util.LinkedHashMap;
import java.util.List;
import org.neo4j.genai.GenAIConfig;
import org.neo4j.genai.ai.text.decide.Answer;
import org.neo4j.genai.ai.text.decide.Question;
import org.neo4j.genai.ai.text.decide.TextDecide;
import org.neo4j.kernel.api.QueryLanguage;
import org.neo4j.kernel.api.procedure.QueryLanguageScope;
import org.neo4j.kernel.impl.util.ValueUtils;
import org.neo4j.procedure.Context;
import org.neo4j.procedure.Description;
import org.neo4j.procedure.Name;
import org.neo4j.procedure.NotThreadSafe;
import org.neo4j.procedure.Sensitive;
import org.neo4j.procedure.UserFunction;
import org.neo4j.values.AnyValue;
import org.neo4j.values.virtual.MapValue;

/** A specialisation of the choice question of {@code ai.text.decide}. */
public class TextClassify {
    static final String DEFAULT_INSTRUCTIONS = "Classify the input into one of the given options";
    private static final String QUESTION_NAME = "classification";

    private static final String CHOICES_DESC =
            "The options to classify the input into. Either a list of options, or a map of the form `{<choice>: <description>}`.";
    private static final String PROVIDER_DESC =
            "The identifier of the provider: 'Azure-OpenAI', 'Bedrock', 'OpenAI', 'Typesafe', 'VertexAI'.";
    private static final String CONF_DESC =
            "Provider specific configuration, use `CALL ai.text.decide.providers()` to find the configuration needed for each provider.";

    @Context
    public TextDecide.Providers providers;

    @Context
    public GenAIConfig genAIConfig;

    @NotThreadSafe
    @UserFunction(name = "ai.text.classify")
    @QueryLanguageScope(scope = {QueryLanguage.CYPHER_25})
    @Description("Classify the input into one of the given choices, with probabilities.")
    public MapValue classify(
            @Name(value = "input", description = "The text to classify.") String input,
            @Name(value = "choices", description = CHOICES_DESC) AnyValue choices,
            @Name(value = "provider", description = PROVIDER_DESC) String providerName,
            @Sensitive @Name(value = "configuration", defaultValue = "{}", description = CONF_DESC)
                    MapValue configuration) {
        requireNonNull(choices, "'choices' must not be null");
        requireNonNull(providerName, "'provider' must not be null");
        requireNonNull(configuration, "'configuration' must not be null");
        final var question = new Question.Choice(
                QUESTION_NAME,
                Question.instructions(configuration, DEFAULT_INSTRUCTIONS),
                Question.parseChoices("'choices'", choices));
        final var provider = providers.configure(providerName, configuration, genAIConfig);
        if (input == null) {
            return null;
        }
        final var answer = provider.decide(input, List.of(question)).stream()
                .filter(a -> a.name().equals(QUESTION_NAME))
                .findFirst()
                .orElseThrow();
        if (!(answer instanceof Answer.ChoiceAnswer choice)) {
            throw new IllegalStateException("Expected a choice answer but got " + answer);
        }
        final var result = new LinkedHashMap<String, Object>();
        result.put("choice", choice.choice());
        result.put("confidence", choice.confidence());
        result.put("probabilities", choice.probabilities());
        return ValueUtils.asMapValue(result);
    }
}
