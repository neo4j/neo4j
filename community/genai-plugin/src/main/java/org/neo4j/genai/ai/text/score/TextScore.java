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

/** A specialisation of the score question of {@code ai.text.decide}. */
public class TextScore {
    static final String DEFAULT_INSTRUCTIONS = "Score the input to one of the given levels";
    private static final String QUESTION_NAME = "score";

    private static final String LEVELS_DESC =
            "The levels to score the input on, ordered lowest first. Either a list of levels, or a list of single entry maps of level to a description of it.";
    private static final String PROVIDER_DESC =
            "The identifier of the provider: 'Azure-OpenAI', 'Bedrock', 'OpenAI', 'Typesafe', 'VertexAI'.";
    private static final String CONF_DESC =
            "Provider specific configuration, use `CALL ai.text.decide.providers()` to find the configuration needed for each provider.";

    @Context
    public TextDecide.Providers providers;

    @Context
    public GenAIConfig genAIConfig;

    @NotThreadSafe
    @UserFunction(name = "ai.text.score")
    @QueryLanguageScope(scope = {QueryLanguage.CYPHER_25})
    @Description("Score the input on the given levels, with probabilities.")
    public MapValue score(
            @Name(value = "input", description = "The text to score.") String input,
            @Name(value = "levels", description = LEVELS_DESC) AnyValue levels,
            @Name(value = "provider", description = PROVIDER_DESC) String providerName,
            @Sensitive @Name(value = "configuration", defaultValue = "{}", description = CONF_DESC)
                    MapValue configuration) {
        requireNonNull(levels, "'levels' must not be null");
        requireNonNull(providerName, "'provider' must not be null");
        requireNonNull(configuration, "'configuration' must not be null");
        final var question = new Question.Score(
                QUESTION_NAME,
                Question.instructions(configuration, DEFAULT_INSTRUCTIONS),
                Question.parseLevels("'levels'", levels));
        final var provider = providers.configure(providerName, configuration, genAIConfig);
        if (input == null) {
            return null;
        }
        final var answer = provider.decide(input, List.of(question)).stream()
                .filter(a -> a.name().equals(QUESTION_NAME))
                .findFirst()
                .orElseThrow();
        if (!(answer instanceof Answer.ScoreAnswer score)) {
            throw new IllegalStateException("Expected a score answer but got " + answer);
        }
        final var result = new LinkedHashMap<String, Object>();
        result.put("score", score.score());
        result.put("confidence", score.confidence());
        result.put("probabilities", score.probabilities());
        return ValueUtils.asMapValue(result);
    }
}
