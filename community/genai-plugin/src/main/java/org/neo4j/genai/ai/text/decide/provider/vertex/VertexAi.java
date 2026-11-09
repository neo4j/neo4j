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
package org.neo4j.genai.ai.text.decide.provider.vertex;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.genai.GenAIConfig;
import org.neo4j.genai.ai.text.decide.Answer;
import org.neo4j.genai.ai.text.decide.Question;
import org.neo4j.genai.ai.text.decide.TextDecide;
import org.neo4j.genai.ai.text.decide.provider.structured.StructuredDecide;
import org.neo4j.genai.ai.text.structuredCompletion.TextStructuredCompletion;
import org.neo4j.genai.util.HttpService;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.values.virtual.MapValue;

/** Vertex AI has no decisions API, so the questions are answered with structured output. */
@ServiceProvider
public class VertexAi implements TextDecide.Provider {
    private final org.neo4j.genai.ai.text.structuredCompletion.provider.vertex.VertexAi structured;

    public VertexAi() {
        this.structured = new org.neo4j.genai.ai.text.structuredCompletion.provider.vertex.VertexAi();
    }

    @VisibleForTesting
    public VertexAi(
            Function<org.neo4j.genai.ai.text.structuredCompletion.provider.vertex.VertexAi.Parameters, URI>
                    baseUriResolver) {
        this.structured = new org.neo4j.genai.ai.text.structuredCompletion.provider.vertex.VertexAi(baseUriResolver);
    }

    public static class Parameters {
        public Optional<String> token; // OAuth Access Token
        public Optional<String> apiKey; // API Key
        public String model;
        public String project;
        public String region;
        public String publisher = "google";
        public Map<String, Object> vendorOptions = Map.of();
    }

    @Override
    public String name() {
        return "VertexAI";
    }

    @Override
    public Class<Parameters> paramType() {
        return Parameters.class;
    }

    @Override
    public TextDecide.Provider.Implementation configure(
            HttpService httpService, MapValue conf, GenAIConfig genAIConfig) {
        return new Impl(name(), structured.configure(httpService, withoutChatHistory(conf), genAIConfig));
    }

    /** The questions are the whole conversation, so a chat history is ignored like any other unknown option. */
    private static MapValue withoutChatHistory(MapValue conf) {
        return conf.filter((key, value) -> !key.equals("chatHistory"));
    }

    private record Impl(String name, TextStructuredCompletion.Provider.Implementation completer)
            implements TextDecide.Provider.Implementation {
        @Override
        public List<Answer> decide(String input, List<Question> questions) {
            return StructuredDecide.decide(completer::complete, name, input, questions);
        }
    }
}
