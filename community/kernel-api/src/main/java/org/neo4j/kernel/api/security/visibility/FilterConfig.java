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
package org.neo4j.kernel.api.security.visibility;

import java.util.List;
import java.util.Map;

/**
 * The settings of one binding of a filter to a database, given by an administrator, for example the property key
 * that holds an expression, or the labels the filter applies to. One filter class can serve different schemas this
 * way. Values are strings, numbers, booleans, or lists of strings.
 *
 * <p>Two keys are read by the kernel itself, not by the filter. When present, they must equal what
 * {@link EntityVisibilityFilter#declaredInputs(FilterConfig)} returns, or the binding is refused:
 * {@value #DECLARED_NODE_INPUTS} and {@value #DECLARED_RELATIONSHIP_INPUTS}, each a list of property keys.
 *
 * @param settings the binding's settings.
 */
public record FilterConfig(Map<String, Object> settings) {
    public static final String DECLARED_NODE_INPUTS = "declaredNodeInputs";
    public static final String DECLARED_RELATIONSHIP_INPUTS = "declaredRelationshipInputs";
    public static final FilterConfig EMPTY = new FilterConfig(Map.of());

    public FilterConfig {
        settings = Map.copyOf(settings);
    }

    public String getString(String key, String defaultValue) {
        Object value = settings.get(key);
        return value == null ? defaultValue : value.toString();
    }

    @SuppressWarnings("unchecked")
    public List<String> getStrings(String key, List<String> defaultValue) {
        Object value = settings.get(key);
        if (value == null) {
            return defaultValue;
        }
        return value instanceof List<?> list ? (List<String>) List.copyOf(list) : List.of(value.toString());
    }
}
