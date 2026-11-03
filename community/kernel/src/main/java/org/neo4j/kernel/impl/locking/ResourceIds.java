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
package org.neo4j.kernel.impl.locking;

import org.neo4j.hashing.HashFunction;
import org.neo4j.internal.kernel.api.PropertyIndexQuery;
import org.neo4j.values.storable.FloatingPointArray;
import org.neo4j.values.storable.FloatingPointValue;
import org.neo4j.values.storable.NumberValues;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

public final class ResourceIds {
    // The hash code function we use for index entries and schema names, since Neo4j 4.0.
    private static final HashFunction HASH_40 = HashFunction.incrementalXXH64();
    private static final long HASH_40_INIT = HASH_40.initialise(0x0123456789abcdefL);

    private ResourceIds() {}

    /**
     * Produces a 64-bit hashcode for locking index entries. Predicates the index finds equal produce the same id,
     * except text or text arrays containing unpaired surrogates, and FLOAT32/FLOAT64 vectors whose coordinates
     * differ only in the sign of zero.
     */
    public static long indexEntryResourceId(int labelId, PropertyIndexQuery.ExactPredicate... predicates) {
        return indexEntryResourceId_4_x(labelId, predicates);
    }

    /**
     * Produces a 64-bit hashcode for strings that are used as names of schema entities, like indexes and constraints.
     * @param schemaName The name to compute a hash code for.
     * @return The hash code for the given schema name.
     */
    public static long schemaNameResourceId(String schemaName) {
        long hash = HASH_40_INIT;
        hash = schemaName.chars().asLongStream().reduce(hash, HASH_40::update);
        return HASH_40.finalise(hash);
    }

    /**
     * This is a stronger, full 64-bit hashing method for schema index entries.
     *
     * @see HashFunction#incrementalXXH64()
     */
    static long indexEntryResourceId_4_x(int labelId, PropertyIndexQuery.ExactPredicate[] predicates) {
        long hash = HASH_40_INIT;
        hash = HASH_40.update(hash, labelId);

        for (PropertyIndexQuery.ExactPredicate predicate : predicates) {
            int propertyKeyId = predicate.propertyKeyId();
            hash = HASH_40.update(hash, propertyKeyId);
            Value value = lockKey(predicate.value());
            hash = value.updateHash(HASH_40, hash);
        }

        return HASH_40.finalise(hash);
    }

    /**
     * Returns the integral form of a floating-point value or array if the index finds it equal to one, else the value.
     */
    private static Value lockKey(Value value) {
        if (value instanceof FloatingPointValue fp) {
            double d = fp.doubleValue();
            return NumberValues.hasEqualLong(d) ? Values.longValue(NumberValues.equalLongCandidate(d)) : value;
        }
        if (value instanceof FloatingPointArray fa) {
            long[] longs = new long[fa.intSize()];
            for (int i = 0; i < longs.length; i++) {
                double d = fa.doubleValue(i);
                if (!NumberValues.hasEqualLong(d)) {
                    return value;
                }
                longs[i] = NumberValues.equalLongCandidate(d);
            }
            return Values.longArray(longs);
        }
        return value;
    }
}
