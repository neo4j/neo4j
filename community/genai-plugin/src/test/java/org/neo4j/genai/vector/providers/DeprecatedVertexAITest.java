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
package org.neo4j.genai.vector.providers;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.genai.vector.providers.DeprecatedVertexAI.Encoder;

class DeprecatedVertexAITest {
    private static final DeprecatedVertexAI PROVIDER = new DeprecatedVertexAI();

    @Nested
    class Configuration extends ConfigurationTestBase<DeprecatedVertexAI.Parameters> {
        // note: may need to updated these as models are deprecated
        private static final Set<String> CURRENT_STABLE_MODELS =
                Set.of("gemini-embedding-001", "text-embedding-005", "text-multilingual-embedding-002");

        protected Configuration() {
            super(
                    PROVIDER,
                    List.of(
                            new RequiredSetting("token", String.class, "STRING", "FAke-t0k3n", 123),
                            new RequiredSetting("projectId", String.class, "STRING", "fake-project", 123)),
                    List.of(new RetiredDefaultSetting(
                            "model",
                            String.class,
                            "STRING",
                            CURRENT_STABLE_MODELS.iterator().next(),
                            123,
                            DeprecatedVertexAI.DEFAULT_BUT_RETIRED_MODEL)),
                    List.of(
                            new OptionalSetting(
                                    "region",
                                    String.class,
                                    "STRING",
                                    DeprecatedVertexAI.DEFAULT_REGION,
                                    123,
                                    Optional.of(DeprecatedVertexAI.DEFAULT_REGION)),
                            new OptionalSetting(
                                    "taskType", String.class, "STRING", "RETRIEVAL_DOCUMENT", 123, Optional.empty()),
                            new OptionalSetting("title", String.class, "STRING", "A Short Tale", 123, Optional.empty()),
                            new OptionalSetting(
                                    "autoTruncate", Boolean.class, "BOOLEAN", true, "true", Optional.empty()),
                            new OptionalSetting("dimensions", Long.class, "INTEGER", 1024, "1024", Optional.empty())),
                    new Models(
                            "model",
                            String.class,
                            CURRENT_STABLE_MODELS,
                            List.of(DeprecatedVertexAI.DEFAULT_BUT_RETIRED_MODEL)));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource
        void supportedRegions(Object region) {
            config.put("region", region);
            assertThatCode(() -> configure(config)).as("supported region").doesNotThrowAnyException();
        }

        private Stream<String> supportedRegions() {
            return DeprecatedVertexAI.SUPPORTED_REGIONS.stream();
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource
        void unsupportedRegions(Object region) {
            config.put("region", region);
            assertThatThrownBy(() -> configure(config), "unsupported region")
                    .isInstanceOf(IllegalArgumentException.class);
        }

        private Stream<Object> unsupportedRegions() {
            return Stream.of("fake-region", "eve.example.org/?");
        }

        @ParameterizedTest(name = "{0}")
        @ValueSource(strings = {"victim/locations/us-central1/x", "p?x=1", "p#f", "../p", "a b", ""})
        void unsafeProjectIds(String projectId) {
            config.put("projectId", projectId);
            assertThatThrownBy(() -> configure(config)).isInstanceOf(IllegalArgumentException.class);
        }

        @ParameterizedTest(name = "{0}")
        @ValueSource(strings = {"text-embedding-005/../x", "m?x=1", "m#f", "a b"})
        void unsafeModels(String model) {
            config.put("model", model);
            assertThatThrownBy(() -> configure(config)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Nested
    class Parsing extends ParsingTestBase {
        protected Parsing() {
            super(Encoder::parseResponse);
        }

        @Override
        Collection<Arguments> parseResponse() {
            return List.of(
                    Arguments.of(new ExpectedVectors(List.of("hello"), List.of(new float[] {1.f, 2.f, 3.f})), """
                            {
                                "predictions": [{
                                    "embeddings": {
                                        "values": [1.0, 2.0, 3.0]
                                    }
                                }]
                            }
                            """),
                    Arguments.of(new ExpectedVectors(List.of("hello"), List.of(new float[] {1.f, 2.f, 3.f})), """
                            {
                                "predictions": [{
                                    "embeddings": {
                                        "values": [1, 2, 3]
                                    }
                                }]
                            }
                            """),
                    Arguments.of(new ExpectedVectors(List.of("hello"), List.of(new float[] {1.f, 2.f, 3.f})), """
                            {
                                "predictions": [{
                                    "embeddings": {
                                        "values": ["1.0", "2.0", "3.0"]
                                    }
                                }]
                            }
                            """),
                    Arguments.of(
                            new ExpectedVectors(
                                    List.of("hello", "olleh"),
                                    List.of(new float[] {1.f, 2.f, 3.f}, new float[] {3.f, 2.f, 1.f})),
                            """
                            {
                                "predictions": [{
                                    "embeddings": {
                                        "values": ["1.0", "2.0", "3.0"]
                                    }
                                },{
                                    "embeddings": {
                                        "values": ["3.0", "2.0", "1.0"]
                                    }
                                }]
                            }
                            """),
                    Arguments.of(
                            new ExpectedError(
                                    List.of("hello"), "Unexpected error occurred while parsing the API response"),
                            """
                            {
                                "predictions": [{
                                    "embeddings": {
                                        "values": ['1.0', '2.0', '3.0']
                                    }
                                }]
                            }
                            """),
                    Arguments.of(
                            new ExpectedError(
                                    List.of("hello"),
                                    "predictions",
                                    "is expected to exist in the response from VertexAI"),
                            """
                            {
                                "data": [{
                                    "embeddings": {
                                        "values": [1.0, 2.0, 3.0]
                                    }
                                }]
                            }
                            """),
                    Arguments.of(
                            new ExpectedError(List.of("hello"), "Expected response to contain an array of embeddings"),
                            """
                            {
                                "predictions": 123
                            }
                            """),
                    Arguments.of(new ExpectedError(List.of("hello"), "Expected to receive 1", "however got 2"), """
                            {
                                "predictions": [{
                                    "embeddings": {
                                        "values": ["1.0", "2.0", "3.0"]
                                    }
                                },{
                                    "embeddings": {
                                        "values": ["3.0", "2.0", "1.0"]
                                    }
                                }]
                            }
                            """),
                    Arguments.of(
                            new ExpectedError(
                                    List.of("hello"),
                                    "embeddings",
                                    "is expected to exist in the response from VertexAI"),
                            """
                            {
                                "predictions": [{
                                    "vectors": {
                                        "values": [1.0, 2.0, 3.0]
                                    }
                                }]
                            }
                            """),
                    Arguments.of(new ExpectedError(List.of("hello"), "Expected 'embeddings' to be an object"), """
                            {
                                "predictions": [{
                                    "embeddings": 123
                                }]
                            }
                            """),
                    Arguments.of(
                            new ExpectedError(
                                    List.of("hello"), "values", "is expected to exist in the response from VertexAI"),
                            """
                            {
                                "predictions": [{
                                    "embeddings": {
                                        "vector": [1.0, 2.0, 3.0]
                                    }
                                }]
                            }
                            """),
                    Arguments.of(new ExpectedError(List.of("hello"), "Expected embedding to be an array"), """
                            {
                                "predictions": [{
                                    "embeddings": {
                                        "values": 123
                                    }
                                }]
                            }
                            """));
        }
    }
}
