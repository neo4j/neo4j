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
package org.neo4j.internal.blockformat;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Random;
import java.util.stream.IntStream;
import org.apache.commons.lang3.ArrayUtils;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class RelationshipTypeBloomFilterTest {
    @Inject
    RandomSupport random;

    @ParameterizedTest
    @ValueSource(ints = {5, 6, 7})
    void simpleTest(int numLongs) {
        RelationshipTypeBloomFilter filter = RelationshipTypeBloomFilter.empty(numLongs);
        filter.add(10);
        assertThat(filter.mayHaveType(10)).isTrue();
        assertThat(filter.mayHaveType(11)).isFalse(); // Might need to be updated if the constants change in the future
    }

    @ParameterizedTest
    @ValueSource(ints = {5, 6, 7})
    void randomTest(int numLongs) {
        int inserts = 20;
        long seed = random.nextLong();
        RelationshipTypeBloomFilter filter = RelationshipTypeBloomFilter.empty(numLongs);

        Random random = new Random(seed);
        for (int i = 0; i < inserts; i++) {
            filter.add(random.nextInt());
        }

        random.setSeed(seed);
        for (int i = 0; i < inserts; i++) {
            assertThat(filter.mayHaveType(random.nextInt())).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {5, 6, 7})
    void serialize(int numLongs) {
        RelationshipTypeBloomFilter filter = RelationshipTypeBloomFilter.empty(numLongs);
        for (int i = 0; i < 20; i++) {
            filter.add(random.nextInt());
        }
        BlockByteBuffer buffer = BlockByteBuffer.wrap(new byte[numLongs * Long.BYTES]);
        filter.serialize(buffer);
        buffer.flip();
        RelationshipTypeBloomFilter filter2 =
                RelationshipTypeBloomFilter.empty(numLongs).deserialize(buffer);
        assertThat(filter).isEqualTo(filter2);
    }

    @ParameterizedTest
    @ValueSource(ints = {5, 6, 7})
    void shouldDoIntersection(int numLongs) {
        // given
        var f1 = RelationshipTypeBloomFilter.empty(numLongs);
        var f2 = RelationshipTypeBloomFilter.empty(numLongs);
        int highType = 10;
        var space = IntStream.range(0, highType).toArray();
        int[] f1Types = random.selection(space, 1, 8, false);
        int[] f2Types = random.selection(space, 1, 8, false);
        for (int type : f1Types) {
            f1.add(type);
        }
        for (int f2Type : f2Types) {
            f2.add(f2Type);
        }

        // when
        var intersection = f1.intersect(f2);

        // then
        var expected = IntSets.immutable.of(IntStream.of(f1Types)
                .filter(t -> ArrayUtils.contains(f2Types, t))
                .toArray());
        for (int type = 0; type < highType; type++) {
            assertThat(intersection.mayHaveType(type)).isEqualTo(expected.contains(type));
        }
    }
}
