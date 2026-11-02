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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.SequencedMap;

/** A provider-agnostic answer to a {@link Question}. */
public sealed interface Answer {
    String name();

    /** The map returned to the user for this answer. */
    Map<String, Object> toMap();

    record PredicateAnswer(String name, double probability) implements Answer {
        @Override
        public Map<String, Object> toMap() {
            final var map = new LinkedHashMap<String, Object>();
            map.put("type", "predicate");
            map.put("probability", probability);
            return map;
        }
    }

    record ChoiceAnswer(String name, String choice, double confidence, SequencedMap<String, Double> probabilities)
            implements Answer {
        @Override
        public Map<String, Object> toMap() {
            final var map = new LinkedHashMap<String, Object>();
            map.put("type", "choice");
            map.put("choice", choice);
            map.put("confidence", confidence);
            map.put("probabilities", probabilities);
            return map;
        }
    }

    /** The probabilities are keyed by level label. */
    record ScoreAnswer(String name, double score, double confidence, SequencedMap<String, Double> probabilities)
            implements Answer {
        @Override
        public Map<String, Object> toMap() {
            final var map = new LinkedHashMap<String, Object>();
            map.put("type", "score");
            map.put("score", score);
            map.put("confidence", confidence);
            map.put("probabilities", probabilities);
            return map;
        }
    }
}
