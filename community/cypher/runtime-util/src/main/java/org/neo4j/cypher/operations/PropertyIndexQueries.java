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
package org.neo4j.cypher.operations;

import static org.neo4j.cypher.operations.CypherCoercions.asStorableValueOrNull;
import static org.neo4j.values.SequenceValue.IterationPreference.RANDOM_ACCESS;
import static org.neo4j.values.storable.Values.NO_VALUE;

import java.util.HashSet;
import java.util.Set;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.neo4j.exceptions.CypherTypeException;
import org.neo4j.internal.kernel.api.PropertyIndexQuery;
import org.neo4j.internal.kernel.api.PropertyIndexQuery.EntityFilterPredicate;
import org.neo4j.util.Preconditions;
import org.neo4j.values.AnyValue;
import org.neo4j.values.SequenceValue;
import org.neo4j.values.storable.LongArray;
import org.neo4j.values.storable.NumberArray;
import org.neo4j.values.storable.Value;
import org.neo4j.values.virtual.ListValue;
import org.neo4j.values.virtual.UnorderedLongSetListValue;

public final class PropertyIndexQueries {
    private PropertyIndexQueries() {
        throw new UnsupportedOperationException("Don't instantiate!");
    }

    public static EntityFilterPredicate matchEntitySet(AnyValue value) {
        return switch (value) {
            case PreparedEntityFilterValue prepared -> PropertyIndexQuery.entityFilter(prepared.filter());
            default -> PropertyIndexQuery.entityFilter(extractLongSet(value));
        };
    }

    public static EntityFilterPredicate intersectionEntitySet(AnyValue[] sets) {
        Preconditions.requireNonEmpty(sets);
        MutableLongSet intersection = LongSets.mutable.withAll(extractLongSet(sets[0]));
        for (int i = 1; i < sets.length; i++) {
            intersection.retainAll(extractLongSet(sets[i]));
        }
        return PropertyIndexQuery.entityFilter(intersection);
    }

    public static PropertyIndexQuery inSetQuery(int property, AnyValue seekValues) {
        return switch (seekValues) {
            case SequenceValue seq
            when seq.iterationPreference() == RANDOM_ACCESS -> {
                Set<Value> seen = new HashSet<>();
                for (int i = 0; i < seq.intSize(); i++) {
                    var value = asStorableValueOrNull(seq.value(i));
                    if (value != null && value != NO_VALUE) {
                        seen.add(value);
                    }
                }
                yield PropertyIndexQuery.inSet(property, seen.toArray(Value[]::new));
            }
            case SequenceValue seq -> {
                var iterator = seq.iterator();
                Set<Value> seen = new HashSet<>();
                while (iterator.hasNext()) {
                    var value = asStorableValueOrNull(iterator.next());
                    if (value != null && value != NO_VALUE) {
                        seen.add(value);
                    }
                }
                yield PropertyIndexQuery.inSet(property, seen.toArray(Value[]::new));
            }
            default ->
                throw CypherTypeException.expectedList(
                        String.valueOf(seekValues),
                        seekValues.prettyPrint(),
                        CypherTypeValueMapper.valueType(seekValues));
        };
    }

    private static LongSet extractLongSet(AnyValue value) {
        return switch (value) {
            case UnorderedLongSetListValue uls -> uls.primitiveLongSet();
            case LongArray a -> LongSets.mutable.of(a.asObject());
            case NumberArray na -> {
                MutableLongSet newSet = LongSets.mutable.withInitialCapacity(na.intSize());
                for (int j = 0; j < na.intSize(); j++) {
                    newSet.add(na.value(j).longValue());
                }
                yield newSet;
            }
            case ListValue list -> {
                // we don't give the set an initial size since in theory
                // calling list.intSize can be O(N).
                MutableLongSet newSet = LongSets.mutable.empty();
                for (AnyValue anyValue : list) {
                    if (anyValue != NO_VALUE) {
                        newSet.add(CypherFunctions.asEntityId(anyValue));
                    }
                }
                yield newSet;
            }
            default ->
                throw CypherTypeException.expectedCollection(
                        String.valueOf(value), value.prettyPrint(), CypherTypeValueMapper.valueType(value));
        };
    }
}
