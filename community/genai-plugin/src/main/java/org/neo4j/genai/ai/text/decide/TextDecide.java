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

import static java.util.Objects.requireNonNull;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.stream.Stream;
import org.eclipse.collections.api.list.ImmutableList;
import org.neo4j.genai.GenAIConfig;
import org.neo4j.genai.util.HttpService;
import org.neo4j.genai.util.provider.NamedProvider;
import org.neo4j.genai.util.provider.ProviderRow;
import org.neo4j.kernel.api.QueryLanguage;
import org.neo4j.kernel.api.procedure.QueryLanguageScope;
import org.neo4j.kernel.impl.util.ValueUtils;
import org.neo4j.procedure.Context;
import org.neo4j.procedure.Description;
import org.neo4j.procedure.Name;
import org.neo4j.procedure.NotThreadSafe;
import org.neo4j.procedure.Procedure;
import org.neo4j.procedure.Sensitive;
import org.neo4j.procedure.UserFunction;
import org.neo4j.values.virtual.MapValue;

public class TextDecide {
    private static final String CONF_DESC =
            "Provider specific configuration, use `CALL ai.text.decide.providers()` to find the configuration needed for each provider.";
    private static final String PROVIDER_DESC =
            "The identifier of the provider: 'Azure-OpenAI', 'Bedrock', 'OpenAI', 'Typesafe', 'VertexAI'.";
    private static final String QUESTIONS_DESC =
            "A map `{<label>: <question>}`. Each question has a `type` ('predicate', 'choice' or 'score') and `instructions`. A 'choice' question also has `choices`, a map `{<choice>: <description>}`. A 'score' question also has `levels`, a list of level labels ordered lowest first.";

    @Context
    public Providers providers;

    @Context
    public GenAIConfig genAIConfig;

    @NotThreadSafe
    @UserFunction(name = "ai.text.decide")
    @QueryLanguageScope(scope = {QueryLanguage.CYPHER_25})
    @Description("Answer a set of predicate, choice and score questions about the input, with probabilities.")
    public MapValue decide(
            @Name(value = "input", description = "The text to answer the questions about.") String input,
            @Name(value = "questions", description = QUESTIONS_DESC) MapValue questions,
            @Name(value = "provider", description = PROVIDER_DESC) String providerName,
            @Sensitive @Name(value = "configuration", defaultValue = "{}", description = CONF_DESC)
                    MapValue configuration) {
        requireNonNull(questions, "'questions' must not be null");
        requireNonNull(providerName, "'provider' must not be null");
        requireNonNull(configuration, "'configuration' must not be null");
        final var parsedQuestions = Question.parse(questions);
        final var provider = providers.configure(providerName, configuration, genAIConfig);
        if (input == null) {
            return null;
        }
        if (parsedQuestions.isEmpty()) {
            // There is nothing to answer
            return questions;
        }
        final var result = new LinkedHashMap<String, Object>();
        for (final var answer : provider.decide(input, parsedQuestions)) {
            result.put(answer.name(), answer.toMap());
        }
        return ValueUtils.asMapValue(result);
    }

    @Procedure(name = "ai.text.decide.providers")
    @QueryLanguageScope(scope = {QueryLanguage.CYPHER_25})
    @Description("Lists the available decision providers.")
    public Stream<ProviderRow> listProviders() {
        return providers.providers().stream().map(ProviderRow::from);
    }

    public interface Provider extends NamedProvider {
        Implementation configure(HttpService httpService, MapValue configuration, GenAIConfig genAIConfig);

        interface Implementation extends NamedProvider.Implementation {
            /** Answers every question, in any order. */
            List<Answer> decide(String input, List<Question> questions);
        }
    }

    public interface Providers extends NamedProvider.Lookup<Provider> {
        Provider.Implementation configure(String name, MapValue configuration, GenAIConfig genAIConfig);

        record Impl(ImmutableList<Provider> providers, HttpService httpService) implements Providers {
            @Override
            public Provider.Implementation configure(String name, MapValue configuration, GenAIConfig genAIConfig) {
                return byName(name).configure(httpService, configuration, genAIConfig);
            }
        }
    }
}
