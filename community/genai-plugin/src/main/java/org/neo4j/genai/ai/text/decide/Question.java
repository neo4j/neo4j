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

import static org.neo4j.values.storable.Values.NO_VALUE;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.SequencedMap;
import org.neo4j.values.AnyValue;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.virtual.ListValue;
import org.neo4j.values.virtual.MapValue;

/** A provider-agnostic question for {@code ai.text.decide}. */
public sealed interface Question {
    String name();

    String instructions();

    /** A yes/no question. What true and false mean is {@code null} if not described. */
    record Predicate(String name, String instructions, String whenTrue, String whenFalse) implements Question {}

    /** Pick one of several choices. A choice description is {@code null} if none was given. */
    record Choice(String name, String instructions, SequencedMap<String, String> choices) implements Question {}

    /** Rate on an ordered scale, lowest level first. A level description is {@code null} if none was given. */
    record Score(String name, String instructions, SequencedMap<String, String> levels) implements Question {}

    /**
     * Parses the questions map given to the function, keeping its iteration order.
     *
     * @throws IllegalArgumentException if a question is malformed
     */
    static List<Question> parse(MapValue questions) {
        final var result = new ArrayList<Question>(questions.size());
        questions.foreach((name, value) -> result.add(parseQuestion(name, value)));
        return result;
    }

    private static Question parseQuestion(String name, AnyValue value) {
        if (!(value instanceof MapValue question)) {
            throw new IllegalArgumentException("Question '%s' must be a MAP".formatted(name));
        }
        final var instructions = text(question.get("instructions"), "'%s'.instructions".formatted(name));
        final var type = text(question.get("type"), "'%s'.type".formatted(name));
        return switch (type.toLowerCase(Locale.ROOT)) {
            case "predicate", "boolean", "noul" -> {
                final var criteria = parseCriteria("'%s'.criteria".formatted(name), question.get("criteria"));
                yield new Predicate(name, instructions, criteria[0], criteria[1]);
            }
            case "choice" ->
                new Choice(name, instructions, parseChoices("'%s'.choices".formatted(name), question.get("choices")));
            case "score" ->
                new Score(name, instructions, parseLevels("'%s'.levels".formatted(name), question.get("levels")));
            default ->
                throw new IllegalArgumentException(
                        "Question '%s' has unknown type '%s', expected one of: predicate, choice, score"
                                .formatted(name, type));
        };
    }

    /**
     * Parses choices given either as a MAP of choice to description, or a LIST of choices without descriptions.
     *
     * @param path how to refer to the value in error messages
     */
    static SequencedMap<String, String> parseChoices(String path, AnyValue value) {
        final var choices = new LinkedHashMap<String, String>();
        if (value instanceof MapValue map) {
            map.foreach((choice, description) -> choices.put(choice, text(description, path + "." + choice)));
        } else if (value instanceof ListValue list) {
            for (final var entry : list) {
                final var choice = text(entry, path);
                if (choices.containsKey(choice)) {
                    throw new IllegalArgumentException("%s must be unique".formatted(path));
                }
                choices.put(choice, null);
            }
        } else {
            throw new IllegalArgumentException("%s must be a MAP of choice to description, or a LIST".formatted(path));
        }
        if (choices.isEmpty()) {
            throw new IllegalArgumentException("%s must not be empty".formatted(path));
        }
        return choices;
    }

    /**
     * Parses levels given as a LIST ordered lowest first, where each level is either a STRING, or a single entry MAP
     * of level to description. A MAP is not accepted as a whole as it would not retain the order.
     *
     * @param path how to refer to the value in error messages
     */
    static SequencedMap<String, String> parseLevels(String path, AnyValue value) {
        if (!(value instanceof ListValue list)) {
            throw new IllegalArgumentException(
                    "%s must be a LIST of STRING, or of single entry MAPs of level to description".formatted(path));
        }
        final var levels = new LinkedHashMap<String, String>();
        for (final var entry : list) {
            final String level;
            String description = null;
            if (entry instanceof MapValue map) {
                if (map.size() != 1) {
                    throw new IllegalArgumentException(
                            "%s must only have MAPs with a single entry of level to description".formatted(path));
                }
                final var single = new String[2];
                map.foreach((k, v) -> {
                    single[0] = k;
                    single[1] = text(v, path + "." + k);
                });
                level = single[0];
                description = single[1];
            } else {
                level = text(entry, path);
            }
            if (levels.containsKey(level)) {
                throw new IllegalArgumentException("%s must be unique".formatted(path));
            }
            levels.put(level, description);
        }
        if (levels.isEmpty()) {
            throw new IllegalArgumentException("%s must not be empty".formatted(path));
        }
        return levels;
    }

    /**
     * Parses an optional MAP describing what {@code true} and {@code false} mean, each an optional STRING.
     *
     * @param path how to refer to the value in error messages
     * @return the description of true and false, either of which is {@code null} if absent
     */
    static String[] parseCriteria(String path, AnyValue value) {
        final var result = new String[2];
        if (value == null || value == NO_VALUE) {
            return result;
        }
        if (!(value instanceof MapValue map)) {
            throw new IllegalArgumentException("%s must be a MAP".formatted(path));
        }
        map.foreach((key, description) -> {
            switch (key) {
                case "true" -> result[0] = text(description, path + ".true");
                case "false" -> result[1] = text(description, path + ".false");
                default ->
                    throw new IllegalArgumentException(
                            "%s has unknown key '%s', expected 'true' or 'false'".formatted(path, key));
            }
        });
        return result;
    }

    /**
     * Reads the optional {@code instructions} STRING from the configuration.
     *
     * @return the instructions, or {@code defaultInstructions} if absent
     */
    static String instructions(MapValue configuration, String defaultInstructions) {
        final var value = configuration.get("instructions");
        if (value == null || value == NO_VALUE) {
            return defaultInstructions;
        }
        return text(value, "'instructions'");
    }

    private static String text(AnyValue value, String path) {
        if (value instanceof TextValue text) {
            return text.stringValue();
        }
        throw new IllegalArgumentException("%s must be a STRING".formatted(path));
    }
}
