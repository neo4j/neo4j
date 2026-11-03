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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.helpers.collection.Iterators.array;
import static org.neo4j.internal.kernel.api.PropertyIndexQuery.exact;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.kernel.api.PropertyIndexQuery.ExactPredicate;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

public class IndexEntryResourceTypeTest {
    private static final int labelId = 1;
    private static final int propertyId = 2;
    private static final Value value = Values.of("value");

    @Test
    void shouldProduceBackwardsCompatibleId() {
        long id = ResourceIds.indexEntryResourceId(labelId, exact(propertyId, value));
        assertThat(id).isEqualTo(6676982443481287192L);
    }

    @Test
    void shouldDifferentiateBetweenIndexes() {
        ExactPredicate pred1 = exact(1, "value");
        ExactPredicate pred2 = exact(1, "value2");
        ExactPredicate pred3 = exact(2, "value");
        ExactPredicate pred4 = exact(2, "value2");

        List<Long> ids = Arrays.asList(
                ResourceIds.indexEntryResourceId(1, array(pred1)),
                ResourceIds.indexEntryResourceId(1, array(pred2)),
                ResourceIds.indexEntryResourceId(1, array(pred3)),
                ResourceIds.indexEntryResourceId(1, array(pred4)),
                ResourceIds.indexEntryResourceId(2, array(pred1)),
                ResourceIds.indexEntryResourceId(1, array(pred1, pred2)),
                ResourceIds.indexEntryResourceId(1, array(pred1, pred2, pred3)),
                ResourceIds.indexEntryResourceId(2, array(pred1, pred2, pred3, pred4)));

        Set<Long> uniqueIds = Iterables.asSet(ids);
        assertThat(ids).hasSize(uniqueIds.size());
    }

    @ParameterizedTest
    @MethodSource("indexEqualTuples")
    void shouldShareIdForIndexEqualValues(Value[] tuple, Value[] otherTuple) {
        assertThat(resourceId(otherTuple)).isEqualTo(resourceId(tuple));
    }

    private static Stream<Arguments> indexEqualTuples() {
        return Stream.of(
                pair(Values.longValue(42), Values.doubleValue(42.0)),
                // These pin the index's current comparison, which treats 0x1p60 as its shortest decimal.
                pair(Values.longValue(1152921504606847000L), Values.doubleValue(0x1p60)),
                pair(Values.longValue(-1152921504606847000L), Values.doubleValue(-0x1p60)),
                pair(
                        Values.longArray(new long[] {1, 1152921504606847000L}),
                        Values.doubleArray(new double[] {1.0, 0x1p60})),
                pair(Values.charValue('a'), Values.utf8Value("a")),
                pair(Values.charArray(new char[] {'a'}), Values.stringArray("a")),
                Arguments.of(
                        new Value[] {Values.stringValue("x"), Values.longValue(42)},
                        new Value[] {Values.stringValue("x"), Values.doubleValue(42.0)}));
    }

    // Value-equal but index-distinct values keep distinct ids.
    @ParameterizedTest
    @MethodSource("indexDistinctTuples")
    void shouldKeepDistinctIdsForIndexDistinctValues(Value[] tuple, Value[] otherTuple) {
        assertThat(resourceId(otherTuple)).isNotEqualTo(resourceId(tuple));
    }

    private static Stream<Arguments> indexDistinctTuples() {
        return Stream.of(
                pair(Values.longValue(0), Values.doubleValue(-0.0)),
                pair(Values.longValue(Long.MAX_VALUE), Values.doubleValue(0x1p63)),
                // Pins the index's current comparison, which treats 0x1p60 as its shortest decimal.
                pair(Values.longValue(1L << 60), Values.doubleValue(0x1p60)),
                pair(Values.longArray(new long[] {1, Long.MAX_VALUE}), Values.doubleArray(new double[] {1.0, 0x1p63})));
    }

    private static Arguments pair(Value first, Value second) {
        return Arguments.of(new Value[] {first}, new Value[] {second});
    }

    private static long resourceId(Value[] tuple) {
        ExactPredicate[] predicates = new ExactPredicate[tuple.length];
        for (int i = 0; i < tuple.length; i++) {
            predicates[i] = exact(i, tuple[i]);
        }
        return ResourceIds.indexEntryResourceId(labelId, predicates);
    }

    @Test
    void mustBeAbleToHashAllTypesWith4xHashFunction() {
        verifyCanHashAllTypes(ResourceIds::indexEntryResourceId_4_x);
    }

    private interface IndexEntryHasher {
        long hash(int labelId, ExactPredicate[] predicates);
    }

    @SuppressWarnings({"UnnecessaryBoxing"})
    private static void verifyCanHashAllTypes(IndexEntryHasher hasher) {
        hasher.hash(42, array(exact(1, "")));
        hasher.hash(42, array(exact(1, "a")));
        hasher.hash(42, array(exact(1, new String[] {})));
        hasher.hash(42, array(exact(1, new String[] {""})));
        hasher.hash(42, array(exact(1, new String[] {"a"})));
        hasher.hash(42, array(exact(1, new String[] {"a", "b"})));
        hasher.hash(42, array(exact(1, true)));
        hasher.hash(42, array(exact(1, new boolean[] {})));
        hasher.hash(42, array(exact(1, new boolean[] {true})));
        hasher.hash(42, array(exact(1, new boolean[] {true, false})));
        hasher.hash(42, array(exact(1, Boolean.valueOf(true))));
        hasher.hash(42, array(exact(1, new Boolean[] {})));
        hasher.hash(42, array(exact(1, new Boolean[] {true})));
        hasher.hash(42, array(exact(1, new Boolean[] {true, false})));
        hasher.hash(42, array(exact(1, (byte) 1)));
        hasher.hash(42, array(exact(1, new byte[] {})));
        hasher.hash(42, array(exact(1, new byte[] {1})));
        hasher.hash(42, array(exact(1, new byte[] {1, 2})));
        hasher.hash(42, array(exact(1, Byte.valueOf((byte) 1))));
        hasher.hash(42, array(exact(1, new Byte[] {})));
        hasher.hash(42, array(exact(1, new Byte[] {1})));
        hasher.hash(42, array(exact(1, new Byte[] {1, 2})));
        hasher.hash(42, array(exact(1, (short) 1)));
        hasher.hash(42, array(exact(1, new short[] {})));
        hasher.hash(42, array(exact(1, new short[] {1})));
        hasher.hash(42, array(exact(1, new short[] {1, 2})));
        hasher.hash(42, array(exact(1, Short.valueOf((short) 1))));
        hasher.hash(42, array(exact(1, new Short[] {})));
        hasher.hash(42, array(exact(1, new Short[] {1})));
        hasher.hash(42, array(exact(1, new Short[] {1, 2})));
        hasher.hash(42, array(exact(1, 'a')));
        hasher.hash(42, array(exact(1, new char[] {})));
        hasher.hash(42, array(exact(1, new char[] {'a'})));
        hasher.hash(42, array(exact(1, new char[] {'a', 'b'})));
        hasher.hash(42, array(exact(1, Character.valueOf('a'))));
        hasher.hash(42, array(exact(1, new Character[] {})));
        hasher.hash(42, array(exact(1, new Character[] {'a'})));
        hasher.hash(42, array(exact(1, new Character[] {'a', 'b'})));
        hasher.hash(42, array(exact(1, (float) 1)));
        hasher.hash(42, array(exact(1, new float[] {})));
        hasher.hash(42, array(exact(1, new float[] {1})));
        hasher.hash(42, array(exact(1, new float[] {1, 2})));
        hasher.hash(42, array(exact(1, Float.valueOf(1))));
        hasher.hash(42, array(exact(1, new Float[] {})));
        hasher.hash(42, array(exact(1, new Float[] {1.0f})));
        hasher.hash(42, array(exact(1, new Float[] {1.0f, 2.0f})));
        hasher.hash(42, array(exact(1, 1)));
        hasher.hash(42, array(exact(1, new int[] {})));
        hasher.hash(42, array(exact(1, new int[] {1})));
        hasher.hash(42, array(exact(1, new int[] {1, 2})));
        hasher.hash(42, array(exact(1, Integer.valueOf(1))));
        hasher.hash(42, array(exact(1, new Integer[] {})));
        hasher.hash(42, array(exact(1, new Integer[] {1})));
        hasher.hash(42, array(exact(1, new Integer[] {1, 2})));
        hasher.hash(42, array(exact(1, 1)));
        hasher.hash(42, array(exact(1, new long[] {})));
        hasher.hash(42, array(exact(1, new long[] {1})));
        hasher.hash(42, array(exact(1, new long[] {1, 2})));
        hasher.hash(42, array(exact(1, Long.valueOf(1))));
        hasher.hash(42, array(exact(1, new Long[] {})));
        hasher.hash(42, array(exact(1, new Long[] {1L})));
        hasher.hash(42, array(exact(1, new Long[] {1L, 2L})));
        hasher.hash(42, array(exact(1, 1.0)));
        hasher.hash(42, array(exact(1, new double[] {})));
        hasher.hash(42, array(exact(1, new double[] {1})));
        hasher.hash(42, array(exact(1, new double[] {1, 2})));
        hasher.hash(42, array(exact(1, Double.valueOf(1.0))));
        hasher.hash(42, array(exact(1, new Double[] {})));
        hasher.hash(42, array(exact(1, new Double[] {1.0})));
        hasher.hash(42, array(exact(1, new Double[] {1.0, 2.0})));

        hasher.hash(42, array(exact(1, ""), exact(~1, "")));
        hasher.hash(42, array(exact(1, "a"), exact(~1, "a")));
        hasher.hash(42, array(exact(1, new String[] {}), exact(~1, new String[] {})));
        hasher.hash(42, array(exact(1, new String[] {""}), exact(~1, new String[] {""})));
        hasher.hash(42, array(exact(1, new String[] {"a"}), exact(~1, new String[] {"a"})));
        hasher.hash(42, array(exact(1, new String[] {"a", "b"}), exact(~1, new String[] {"a", "b"})));
        hasher.hash(42, array(exact(1, true), exact(~1, true)));
        hasher.hash(42, array(exact(1, new boolean[] {}), exact(~1, new boolean[] {})));
        hasher.hash(42, array(exact(1, new boolean[] {true}), exact(~1, new boolean[] {true})));
        hasher.hash(42, array(exact(1, new boolean[] {true, false}), exact(~1, new boolean[] {true, false})));
        hasher.hash(42, array(exact(1, Boolean.valueOf(true)), exact(~1, Boolean.valueOf(true))));
        hasher.hash(42, array(exact(1, new Boolean[] {}), exact(~1, new Boolean[] {})));
        hasher.hash(42, array(exact(1, new Boolean[] {true}), exact(~1, new Boolean[] {true})));
        hasher.hash(42, array(exact(1, new Boolean[] {true, false}), exact(~1, new Boolean[] {true, false})));
        hasher.hash(42, array(exact(1, (byte) 1), exact(~1, (byte) 1)));
        hasher.hash(42, array(exact(1, new byte[] {}), exact(~1, new byte[] {})));
        hasher.hash(42, array(exact(1, new byte[] {1}), exact(~1, new byte[] {1})));
        hasher.hash(42, array(exact(1, new byte[] {1, 2}), exact(~1, new byte[] {1, 2})));
        hasher.hash(42, array(exact(1, Byte.valueOf((byte) 1)), exact(~1, Byte.valueOf((byte) 1))));
        hasher.hash(42, array(exact(1, new Byte[] {}), exact(~1, new Byte[] {})));
        hasher.hash(42, array(exact(1, new Byte[] {1}), exact(~1, new Byte[] {1})));
        hasher.hash(42, array(exact(1, new Byte[] {1, 2}), exact(~1, new Byte[] {1, 2})));
        hasher.hash(42, array(exact(1, (short) 1), exact(~1, (short) 1)));
        hasher.hash(42, array(exact(1, new short[] {}), exact(~1, new short[] {})));
        hasher.hash(42, array(exact(1, new short[] {1}), exact(~1, new short[] {1})));
        hasher.hash(42, array(exact(1, new short[] {1, 2}), exact(~1, new short[] {1, 2})));
        hasher.hash(42, array(exact(1, Short.valueOf((short) 1)), exact(~1, Short.valueOf((short) 1))));
        hasher.hash(42, array(exact(1, new Short[] {}), exact(~1, new Short[] {})));
        hasher.hash(42, array(exact(1, new Short[] {1}), exact(~1, new Short[] {1})));
        hasher.hash(42, array(exact(1, new Short[] {1, 2}), exact(~1, new Short[] {1, 2})));
        hasher.hash(42, array(exact(1, 'a'), exact(~1, 'a')));
        hasher.hash(42, array(exact(1, new char[] {}), exact(~1, new char[] {})));
        hasher.hash(42, array(exact(1, new char[] {'a'}), exact(~1, new char[] {'a'})));
        hasher.hash(42, array(exact(1, new char[] {'a', 'b'}), exact(~1, new char[] {'a', 'b'})));
        hasher.hash(42, array(exact(1, Character.valueOf('a')), exact(~1, Character.valueOf('a'))));
        hasher.hash(42, array(exact(1, new Character[] {}), exact(~1, new Character[] {})));
        hasher.hash(42, array(exact(1, new Character[] {'a'}), exact(~1, new Character[] {'a'})));
        hasher.hash(42, array(exact(1, new Character[] {'a', 'b'}), exact(~1, new Character[] {'a', 'b'})));
        hasher.hash(42, array(exact(1, (float) 1), exact(~1, (float) 1)));
        hasher.hash(42, array(exact(1, new float[] {}), exact(~1, new float[] {})));
        hasher.hash(42, array(exact(1, new float[] {1}), exact(~1, new float[] {1})));
        hasher.hash(42, array(exact(1, new float[] {1, 2}), exact(~1, new float[] {1, 2})));
        hasher.hash(42, array(exact(1, Float.valueOf(1)), exact(~1, Float.valueOf(1))));
        hasher.hash(42, array(exact(1, new Float[] {}), exact(~1, new Float[] {})));
        hasher.hash(42, array(exact(1, new Float[] {1.0f}), exact(~1, new Float[] {1.0f})));
        hasher.hash(42, array(exact(1, new Float[] {1.0f, 2.0f}), exact(~1, new Float[] {1.0f, 2.0f})));
        hasher.hash(42, array(exact(1, 1), exact(~1, 1)));
        hasher.hash(42, array(exact(1, new int[] {}), exact(~1, new int[] {})));
        hasher.hash(42, array(exact(1, new int[] {1}), exact(~1, new int[] {1})));
        hasher.hash(42, array(exact(1, new int[] {1, 2}), exact(~1, new int[] {1, 2})));
        hasher.hash(42, array(exact(1, Integer.valueOf(1)), exact(~1, Integer.valueOf(1))));
        hasher.hash(42, array(exact(1, new Integer[] {}), exact(~1, new Integer[] {})));
        hasher.hash(42, array(exact(1, new Integer[] {1}), exact(~1, new Integer[] {1})));
        hasher.hash(42, array(exact(1, new Integer[] {1, 2}), exact(~1, new Integer[] {1, 2})));
        hasher.hash(42, array(exact(1, 1), exact(~1, 1)));
        hasher.hash(42, array(exact(1, new long[] {}), exact(~1, new long[] {})));
        hasher.hash(42, array(exact(1, new long[] {1}), exact(~1, new long[] {1})));
        hasher.hash(42, array(exact(1, new long[] {1, 2}), exact(~1, new long[] {1, 2})));
        hasher.hash(42, array(exact(1, Long.valueOf(1)), exact(~1, Long.valueOf(1))));
        hasher.hash(42, array(exact(1, new Long[] {}), exact(~1, new Long[] {})));
        hasher.hash(42, array(exact(1, new Long[] {1L}), exact(~1, new Long[] {1L})));
        hasher.hash(42, array(exact(1, new Long[] {1L, 2L}), exact(~1, new Long[] {1L, 2L})));
        hasher.hash(42, array(exact(1, 1.0), exact(~1, 1.0)));
        hasher.hash(42, array(exact(1, new double[] {}), exact(~1, new double[] {})));
        hasher.hash(42, array(exact(1, new double[] {1}), exact(~1, new double[] {1})));
        hasher.hash(42, array(exact(1, new double[] {1, 2}), exact(~1, new double[] {1, 2})));
        hasher.hash(42, array(exact(1, Double.valueOf(1.0)), exact(~1, Double.valueOf(1.0))));
        hasher.hash(42, array(exact(1, new Double[] {}), exact(~1, new Double[] {})));
        hasher.hash(42, array(exact(1, new Double[] {1.0}), exact(~1, new Double[] {1.0})));
        hasher.hash(42, array(exact(1, new Double[] {1.0, 2.0}), exact(~1, new Double[] {1.0, 2.0})));
    }
}
