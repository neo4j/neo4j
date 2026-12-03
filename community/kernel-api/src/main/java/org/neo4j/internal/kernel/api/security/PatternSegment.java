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
package org.neo4j.internal.kernel.api.security;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.neo4j.internal.helpers.NameUtil;
import org.neo4j.util.Preconditions;
import org.neo4j.values.storable.DateTimeValue;
import org.neo4j.values.storable.DateValue;
import org.neo4j.values.storable.DurationValue;
import org.neo4j.values.storable.LocalDateTimeValue;
import org.neo4j.values.storable.LocalTimeValue;
import org.neo4j.values.storable.PointValue;
import org.neo4j.values.storable.TextArray;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.TimeValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

public interface PatternSegment extends Segment {

    default String labelsString() {
        return labels().isEmpty()
                ? ""
                : labels().stream().sorted().map(NameUtil::escapeName).collect(Collectors.joining("|", ":", ""));
    }

    default String nodeString() {
        return String.format("(n%s)", labelsString());
    }

    default String propertyString() {
        return String.format("n.%s", NameUtil.escapeName(property()));
    }

    Set<String> ALL_LABELS = Set.of();

    Set<String> labels();

    String property();

    String pattern();

    @Override
    default boolean satisfies(Segment segment) {
        throw new UnsupportedOperationException();
    }

    @Override
    default String toCypherSnippet() {
        return String.format("FOR %s", pattern());
    }

    record ValuePatternSegment(
            Set<String> labels, String property, Value value, PropertyRule.ComparisonOperator operator)
            implements PatternSegment {

        public ValuePatternSegment(String property, Value value, PropertyRule.ComparisonOperator operator) {
            this(ALL_LABELS, property, value, operator);
        }

        public ValuePatternSegment {
            Preconditions.requireNonNull(labels, "labels must not be null");
            Preconditions.requireNonNull(property, "property must not be null");
            Preconditions.requireNonNull(value, "value must not be null");
            Preconditions.checkArgument(
                    value != Values.NO_VALUE, "value must not be NO_VALUE. Use NullPatternSegment for this purpose.");
        }

        @Override
        public String pattern() {
            return String.format(
                    "%s WHERE %s",
                    nodeString(), this.operator.toPredicateString(propertyString(), prettyPrintValue(this.value)));
        }

        @Override
        public String toString() {
            return String.format("FOR(%s)", pattern());
        }

        private String prettyPrintValue(Value value) {
            String method = null;
            String prettyPrintedValue = value.prettyPrint();

            if (value instanceof TextValue textValue) {
                // StringValue.prettyPrint() wraps the raw value in quotes without escaping; render as a
                // Cypher string literal that round-trips through the parser instead
                prettyPrintedValue = "'" + NameUtil.escapeSingleQuotes(textValue.stringValue()) + "'";
            } else if (value instanceof TextArray textArray) {
                // TextArray.prettyPrint() delegates to the same unescaped element rendering
                prettyPrintedValue = IntStream.range(0, textArray.intSize())
                        .mapToObj(i -> prettyPrintValue((Value) textArray.value(i)))
                        .collect(Collectors.joining(", ", "[", "]"));
            } else if (value instanceof DateValue) {
                method = "date";
            } else if (value instanceof LocalDateTimeValue) {
                method = "localdatetime";
            } else if (value instanceof DateTimeValue) {
                method = "datetime";
            } else if (value instanceof LocalTimeValue) {
                method = "localtime";
            } else if (value instanceof TimeValue) {
                method = "time";
            } else if (value instanceof DurationValue) {
                method = "duration";
            } else if (value instanceof PointValue) {
                prettyPrintedValue = value.toString();
            }
            return method == null ? prettyPrintedValue : String.format("%s('%s')", method, prettyPrintedValue);
        }
    }

    record NullPatternSegment(Set<String> labels, String property, PropertyRule.NullOperator operator)
            implements PatternSegment {

        public NullPatternSegment(String property, PropertyRule.NullOperator operator) {
            this(ALL_LABELS, property, operator);
        }

        public NullPatternSegment {
            Preconditions.requireNonNull(labels, "labels must not be null");
            Preconditions.requireNonNull(property, "property must not be null");
        }

        @Override
        public String pattern() {
            return String.format("%s WHERE %s", nodeString(), this.operator.toPredicateString(propertyString()));
        }

        @Override
        public String toString() {
            return String.format("FOR(%s)", pattern());
        }
    }
}
