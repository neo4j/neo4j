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
package org.neo4j.values.storable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.values.storable.NumberValues.hash;
import static org.neo4j.values.utils.AnyValueTestUtil.assertNotEqual;
import static org.neo4j.values.virtual.VirtualValueTestUtil.toAnyValue;

import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.Test;

class NumberValuesTest {

    @Test
    void shouldHashNaN() {
        assertThat(hash(Double.NaN)).isEqualTo(hash(Float.NaN));
    }

    @Test
    void shouldHashInfinite() {
        assertThat(hash(Double.NEGATIVE_INFINITY)).isEqualTo(hash(Float.NEGATIVE_INFINITY));
        assertThat(hash(Double.POSITIVE_INFINITY)).isEqualTo(hash(Float.POSITIVE_INFINITY));
    }

    @Test
    void shouldHandleNaNCorrectly() {
        assertNotEqual(toAnyValue(Double.NaN), toAnyValue(Double.NaN));
        assertNotEqual(toAnyValue(1), toAnyValue(Double.NaN));
        assertNotEqual(toAnyValue(Double.NaN), toAnyValue(1));
    }

    @Test
    void shouldHashIntegralDoubleAsLong() {
        assertThat(hash(1337d)).isEqualTo(hash(1337L));
    }

    @Test
    void shouldGiveSameResultEvenWhenArraysContainDifferentTypes() {
        int[] ints = new int[32];
        long[] longs = new long[32];

        Random r = ThreadLocalRandom.current();
        for (int i = 0; i < 32; i++) {
            int nextInt = r.nextInt();
            ints[i] = nextInt;
            longs[i] = nextInt;
        }

        assertThat(hash(ints)).isEqualTo(hash(longs));
    }

    @Test
    void shouldGiveSameHashForLongsAndInts() {
        Random r = ThreadLocalRandom.current();
        for (int i = 0; i < 1_000_000; i++) {
            int anInt = r.nextInt();
            assertThat(anInt).isEqualTo(hash(anInt));
        }
    }

    @Test
    void shouldGiveSameResultEvenWhenArraysContainDifferentTypes2() {
        byte[] bytes = new byte[32];
        short[] shorts = new short[32];

        Random r = ThreadLocalRandom.current();
        for (int i = 0; i < 32; i++) {
            byte nextByte = ((Number) (r.nextInt())).byteValue();
            bytes[i] = nextByte;
            shorts[i] = nextByte;
        }

        assertThat(hash(bytes)).isEqualTo(hash(shorts));
    }

    // hasEqualLong and equalLongCandidate must agree with compareDoubleAgainstLong
    @Test
    void shouldKeepHasEqualLongAndEqualLongCandidateInAgreementWithCompareDoubleAgainstLong() {
        assertAgreementWithComparison(
                0.0,
                -0.0,
                0.5,
                -0.5,
                1.5,
                42.0,
                -42.0,
                Double.NaN,
                Double.MIN_VALUE,
                Double.POSITIVE_INFINITY,
                Double.NEGATIVE_INFINITY,
                Double.MAX_VALUE,
                0x1p53,
                Math.nextDown(0x1p53),
                Math.nextUp(0x1p53),
                -0x1p53,
                Math.nextUp(-0x1p53),
                Math.nextDown(-0x1p53),
                0x1p60,
                Math.nextDown(0x1p60),
                Math.nextUp(0x1p60),
                -0x1p60,
                Math.nextDown(-0x1p60),
                Math.nextUp(-0x1p60),
                0x1p63,
                Math.nextDown(0x1p63),
                Math.nextUp(0x1p63),
                -0x1p63,
                Math.nextUp(-0x1p63),
                Math.nextDown(-0x1p63),
                (double) Long.MAX_VALUE,
                (double) Long.MIN_VALUE,
                1e100,
                -1e100);

        Random random = new Random(42);
        for (int i = 0; i < 10_000; i++) {
            assertAgreementWithComparison((double) random.nextLong());
            assertAgreementWithComparison(Double.longBitsToDouble(random.nextLong()));
            assertAgreementWithComparison(random.nextDouble() * Math.pow(2.0, random.nextInt(-20, 70)));
        }

        // Densely sample the range where the comparison uses BigDecimal, i.e. the equalLongCandidate fast path.
        long minBits = Double.doubleToLongBits(0x1p53);
        long maxBits = Double.doubleToLongBits(0x1p63);
        for (int i = 0; i < 10_000; i++) {
            double value = Double.longBitsToDouble(minBits + (long) (random.nextDouble() * (maxBits - minBits)));
            assertAgreementWithComparison(value, -value);
        }
    }

    private static void assertAgreementWithComparison(double... values) {
        for (double value : values) {
            long candidate = NumberValues.equalLongCandidate(value);
            boolean comparisonFindsEqual = NumberValues.compareDoubleAgainstLong(value, candidate) == 0;
            assertThat(NumberValues.hasEqualLong(value))
                    .as("hasEqualLong(%s) should agree with compareDoubleAgainstLong(%s, %d)", value, value, candidate)
                    .isEqualTo(comparisonFindsEqual);
            if (comparisonFindsEqual) {
                assertThat(NumberValues.compareDoubleAgainstLong(value, candidate - 1))
                        .as(
                                "compareDoubleAgainstLong(%s, %d) should not find a neighbour long equal",
                                value, candidate - 1)
                        .isNotEqualTo(0);
                assertThat(NumberValues.compareDoubleAgainstLong(value, candidate + 1))
                        .as(
                                "compareDoubleAgainstLong(%s, %d) should not find a neighbour long equal",
                                value, candidate + 1)
                        .isNotEqualTo(0);
            }
        }
    }
}
