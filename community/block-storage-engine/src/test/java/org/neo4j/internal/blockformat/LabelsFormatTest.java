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
import static org.neo4j.internal.blockformat.LabelsFormat.calculateLabelsSize;
import static org.neo4j.internal.blockformat.LabelsFormat.calculateNumBitsPerLabel;

import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.blockformat.LabelsFormat.HeaderState;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class LabelsFormatTest {
    @Inject
    private RandomSupport random;

    @Test
    void shouldWriteAndReadSingleSmallLabel() {
        assertReadEqualsWritten(randomLabels(1, 0, 100));
    }

    @Test
    void shouldWriteAndReadACoupleOfSmallLabels() {
        assertReadEqualsWritten(randomLabels(random.nextInt(2, 5), 1, 50));
    }

    @Test
    void shouldWriteAndReadMediumAmountOfAverageSizedLabels() {
        assertReadEqualsWritten(randomLabels(random.nextInt(4, 6), 1, 800));
    }

    @Test
    void shouldWriteAndReadLargeAmountOfLargeLabels() {
        assertReadEqualsWritten(randomLabels(random.nextInt(10, 50), 1, 10_000));
    }

    @Test
    void shouldWriteAndReadLargeAmountOfSmallLabels() {
        assertReadEqualsWritten(randomLabels(random.nextInt(30, 100), 1, 4));
    }

    @Test
    void maximumBitsPerLabelCoverage() {
        // this is from a failing random test where the extended label format has 32 multiples of 0b01 => 64 bits
        final var labels = IntStream.rangeClosed(1, 32).toArray();
        assertThat(LabelsFormat.validate(bufferForLabels(labels), 10))
                .as("all bits per label set in the long is allowed")
                .isEqualTo(HeaderState.EXPECTED);
    }

    @Test
    void negativeDiffHasStateOfInvalidBitsPerLabel() {
        assertThat(LabelsFormat.validate(bufferForLabels(13, 1), 10))
                .as("reverse natural ordering is not allowed")
                .isEqualTo(HeaderState.INVALID_BIT_PER_LABEL);
    }

    @Test
    void labelLengthTooLargeHasStateOfExcessBytes() {
        final var threeByteVariant = new int[] {250, 256};
        final var fiveByteVariant = new int[] {1, 2, 13, 34, 35, 37};

        assertThat(calculateState(3, b -> b.put(LabelsFormat.threeByteVariantHeader(3, 8)), threeByteVariant))
                .as("header specifies a label length greater than buffer data")
                .isEqualTo(HeaderState.EXCESS_BYTES);

        assertThat(calculateState(5, b -> b.put(LabelsFormat.fiveByteVariantHeader(7, 5)), fiveByteVariant))
                .as("header specifies a label length greater than buffer data")
                .isEqualTo(HeaderState.EXCESS_BYTES);
    }

    @Test
    void bitsPerLabelTooLargeHasStateOfExcessBytes() {
        final var threeByteVariant = new int[] {1, 2, 3};
        final var fiveByteVariant = new int[] {1, 2, 13, 24, 34, 35, 37};

        assertThat(calculateState(3, b -> b.put(LabelsFormat.threeByteVariantHeader(3, 6)), threeByteVariant))
                .as("total label length is greater than actual labels buffer")
                .isEqualTo(HeaderState.EXCESS_BYTES);

        assertThat(calculateState(5, b -> b.put(LabelsFormat.fiveByteVariantHeader(7, 5)), fiveByteVariant))
                .as("total label length is greater than actual labels buffer")
                .isEqualTo(HeaderState.EXCESS_BYTES);
    }

    @Test
    void bitsPerLabelDoesNotFitRequiredSizeHasStateOfExcessBits() {
        final var extendedVariant = new int[] {1, 100000, 200000, 300000, 400000, 500000, 600000};
        assertThat(calculateState(18, b -> b.put(LabelsFormat.extendedVariantHeader(18)), extendedVariant))
                .as("updated bits per label is invalid")
                .isEqualTo(HeaderState.EXCESS_BITS);
    }

    @Test
    void labelLengthTooSmallHasStateOfExcessBits() {
        final var threeByteVariant = new int[] {250, 256};
        final var fiveByteVariant = new int[] {1, 2, 13, 34, 35, 37};

        assertThat(calculateState(3, b -> b.put(LabelsFormat.threeByteVariantHeader(1, 8)), threeByteVariant))
                .as("shifted label length leaves non-zero bits in buffer")
                .isEqualTo(HeaderState.EXCESS_BITS);

        assertThat(calculateState(5, b -> b.put(LabelsFormat.fiveByteVariantHeader(5, 5)), fiveByteVariant))
                .as("shifted label length leaves non-zero bits in buffer")
                .isEqualTo(HeaderState.EXCESS_BITS);
    }

    @Test
    void bitsPerLabelTooSmallHasStateOfExcessBits() {
        final var threeByteVariant = new int[] {1, 255};
        final var fiveByteVariant = new int[] {1, 2, 13, 34, 35, 37};
        final var extendedVariant = new int[] {1, 100000, 200000, 300000, 400000, 500000, 600000};

        assertThat(calculateState(3, b -> b.put(LabelsFormat.threeByteVariantHeader(2, 7)), threeByteVariant))
                .as("shifted label length leaves non-zero bits in buffer")
                .isEqualTo(HeaderState.EXCESS_BITS);

        assertThat(calculateState(5, b -> b.put(LabelsFormat.fiveByteVariantHeader(6, 4)), fiveByteVariant))
                .as("shifted label length leaves non-zero bits in buffer")
                .isEqualTo(HeaderState.EXCESS_BITS);

        assertThat(calculateState(18, b -> b.put(LabelsFormat.extendedVariantHeader(15)), extendedVariant))
                .as("shifted label length leaves non-zero bits in buffer")
                .isEqualTo(HeaderState.EXCESS_BITS);
    }

    @Test
    final void labelsSize() {
        final var threeByteSize = Byte.BYTES + Short.BYTES;
        final var fiveByteSize = Byte.BYTES + Integer.BYTES;
        final IntFunction<Integer> extendedLabelsSize = (int multiples) -> Short.BYTES + (multiples * Long.BYTES);

        // no labels case
        assertThat(calculateLabelsSize((int[]) null)).isEqualTo(0);
        assertThat(calculateLabelsSize()).isEqualTo(0);

        // 3-byte variant
        assertThat(calculateLabelsSize(0)).isEqualTo(threeByteSize);
        assertThat(calculateLabelsSize(1)).isEqualTo(threeByteSize);
        assertThat(calculateLabelsSize(0, 1, 2, 3)).isEqualTo(threeByteSize);
        assertThat(calculateLabelsSize(1 << 10)).isEqualTo(threeByteSize);
        assertThat(calculateLabelsSize(1 << 15)).isEqualTo(threeByteSize);

        // 5-byte variant
        assertThat(calculateLabelsSize(0, 1 << 14)).isEqualTo(fiveByteSize);
        assertThat(calculateLabelsSize(0, 1, 2, 3, 4, 5, 6, 7)).isEqualTo(fiveByteSize);

        // extended-byte variant - goes up in multiples of Long.BYTES
        assertThat(calculateLabelsSize(0, 1, 2, 3, 4, 5, 6, 7, 8)).isEqualTo(extendedLabelsSize.apply(1));
        assertThat(calculateLabelsSize(0, 1, 1 << 14)).isEqualTo(extendedLabelsSize.apply(1));
        assertThat(calculateLabelsSize(1 << 16)).isEqualTo(extendedLabelsSize.apply(1));
        assertThat(calculateLabelsSize(1 << 12, 1 << 14, 1 << 16)).isEqualTo(extendedLabelsSize.apply(1));
        assertThat(calculateLabelsSize(1 << 12, 1 << 14, 1 << 16, 1 << 18)).isEqualTo(extendedLabelsSize.apply(2));
        assertThat(calculateLabelsSize(1 << 24, 1 << 26, 1 << 28, 1 << 30)).isEqualTo(extendedLabelsSize.apply(2));
        assertThat(calculateLabelsSize(1 << 22, 1 << 24, 1 << 26, 1 << 28, 1 << 30))
                .isEqualTo(extendedLabelsSize.apply(3));
    }

    @Test
    void calculateLabelsSizeAndWriteAndReaderShouldAgreeAtAllBoundaries() {
        for (int bitsPerLabel = 2; bitsPerLabel <= 31; bitsPerLabel++) {
            int maxCount = (Long.SIZE * 5) / bitsPerLabel + 5;
            for (int count = 1; count <= maxCount; count++) {
                int[] labels = labelsRequiringExactlyBitsPerLabel(count, bitsPerLabel);
                assertThat(calculateNumBitsPerLabel(labels))
                        .as("generator should hit bpl=%d for count=%d", bitsPerLabel, count)
                        .isEqualTo(bitsPerLabel);
                assertReadEqualsWritten(labels);
            }
        }
    }

    @RepeatedTest(1_000)
    void calculateLabelsSizeAndWriteAndReaderShouldAgreeOnRandomShapes() {
        int count = random.nextInt(1, 200);
        // Mix of stride ranges so we cover small/medium/large deltas and end up across
        // 3B / 5B / extended variants and many carrier-flush positions.
        int strideMax = random.among(new int[] {2, 5, 50, 1_000, 100_000, 1 << 24});
        int[] labels = randomLabels(count, 1, strideMax);
        assertReadEqualsWritten(labels);
    }

    @Test
    void shouldHandleDataFromLong() {
        assertCanReadLabelsFromLong(IntSets.immutable.of(1, 2, 3, 7));
        assertCanReadLabelsFromLong(IntSets.immutable.of(1, 2, 3, 7, 15, 22));
        for (int i = 0; i < 100; i++) {
            assertCanReadLabelsFromLong(IntSets.immutable.withAll(random.ints(random.nextInt(4) + 1, 0, 256)));
        }
    }

    private static void assertCanReadLabelsFromLong(IntSet labels) {
        BlockByteBuffer buf = bufferForLabels(labels.toSortedArray());
        assertThat(buf.limit()).isLessThanOrEqualTo(Long.BYTES);
        buf.limit(Long.BYTES);

        long data = buf.getLong();
        var compactLabelBuffer = LabelsFormat.Reader.compactLabelBuffer(data);

        LabelsFormat.Reader reader = new LabelsFormat.Reader();
        reader.initialize(compactLabelBuffer, Long.BYTES);

        MutableIntSet readLabels = IntSets.mutable.empty();
        while (reader.next()) {
            readLabels.add(reader.label());
        }

        assertThat(readLabels).isEqualTo(labels);
    }

    /**
     * Build a sorted, ascending label array whose {@code calculateNumBitsPerLabel} is exactly {@code bitsPerLabel}.
     * The first label is {@code 1 << (bitsPerLabel - 1)} which forces the very first delta to require exactly
     * num bits; subsequent labels are at the smallest possible stride so that later deltas (which are computed
     * against {@code prev = label - 1}) require only 2 bits and cannot raise the maximum.
     */
    private static int[] labelsRequiringExactlyBitsPerLabel(int count, int bitsPerLabel) {
        int firstValue = 1 << (bitsPerLabel - 1);
        int[] labels = new int[count];
        for (int i = 0; i < count; i++) {
            labels[i] = firstValue + i;
        }
        return labels;
    }

    private int[] randomLabels(int count, int strideMin, int strideMax) {
        int[] labels = new int[count];
        int prev = 0;
        for (int i = 0; i < labels.length; i++) {
            int stride = random.nextInt(strideMin, strideMax);
            labels[i] = prev + stride;
            prev += stride;
        }
        return labels;
    }

    private static BlockByteBuffer bufferForLabels(int... labels) {
        BlockByteBuffer buffer = BlockByteBuffer.wrap(new byte[10 + labels.length * 4]);
        LabelsFormat.write(labels, buffer);
        return buffer.flip();
    }

    private static void assertReadEqualsWritten(int[] labels) {
        BlockByteBuffer buffer = bufferForLabels(labels);
        final var labelsSize = buffer.limit();
        assertThat(labelsSize).isEqualTo(calculateLabelsSize(labels));

        LabelsFormat.Reader reader = new LabelsFormat.Reader();
        final var length = reader.initialize(buffer, labelsSize);
        assertThat(length).isEqualTo(labels.length);
        for (int label : labels) {
            assertThat(reader.next()).isTrue();
            assertThat(reader.label()).isEqualTo(label);
        }
        assertThat(reader.next()).isFalse();
    }

    private static HeaderState calculateState(int dataSize, Consumer<BlockByteBuffer> modifier, int... labels) {
        final var buffer = bufferForLabels(labels);
        assertThat(LabelsFormat.validate(buffer.position(0), dataSize)).isEqualTo(HeaderState.EXPECTED);
        modifier.accept(buffer);
        return LabelsFormat.validate(buffer.position(0), dataSize);
    }
}
