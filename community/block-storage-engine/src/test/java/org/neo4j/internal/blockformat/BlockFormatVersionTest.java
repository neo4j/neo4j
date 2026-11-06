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

import java.util.Arrays;
import java.util.function.Function;
import org.assertj.core.api.SoftAssertions;
import org.assertj.core.api.junit.jupiter.InjectSoftAssertions;
import org.assertj.core.api.junit.jupiter.SoftAssertionsExtension;
import org.eclipse.collections.api.RichIterable;
import org.eclipse.collections.api.factory.SortedSets;
import org.eclipse.collections.api.ordered.OrderedIterable;
import org.eclipse.collections.api.tuple.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.test.arguments.KernelVersionSource;

@ExtendWith(SoftAssertionsExtension.class)
class BlockFormatVersionTest {

    @InjectSoftAssertions
    private SoftAssertions softly;

    @Test
    void transpositionOfTestMappingsShouldBeEquivalent() {
        softlyAssertThatKernelVersionsAreSequentialAndExtremeIsConsistent(
                "earliest",
                BlockFormatVersionTest::earliestSupportedFormatVersion,
                BlockFormatVersionTest::earliestKernelVersionSupporting,
                RichIterable::min,
                OrderedIterable::getLast);

        softlyAssertThatKernelVersionsAreSequentialAndExtremeIsConsistent(
                "latest",
                BlockFormatVersionTest::latestSupportedFormatVersion,
                BlockFormatVersionTest::latestKernelVersionSupporting,
                RichIterable::max,
                OrderedIterable::getFirst);
    }

    @ParameterizedTest
    @KernelVersionSource
    void kernelVersionsKnowTheirSupportedFormatVersions(KernelVersion kernelVersion) {
        softlyAssertThatKernelVersionKnowTheirExtremeFormatVersions(
                "latest",
                kv -> Arrays.stream(BlockStoreVersions.INSTANCE.knownFormats)
                        .map(BlockStoreVersion::layoutVersion)
                        .distinct()
                        .map(lv -> lv.latestSupportedVersion(kernelVersion))
                        .filter(fv -> fv != BlockFormatVersion.UNKNOWN)
                        .findFirst()
                        .orElse(BlockFormatVersion.UNKNOWN),
                BlockFormatVersionTest::latestSupportedFormatVersion,
                kernelVersion);
    }

    private void softlyAssertThatKernelVersionKnowTheirExtremeFormatVersions(
            String descriptor,
            Function<KernelVersion, BlockFormatVersion> kernelToFormatActual,
            Function<KernelVersion, BlockFormatVersion> kernelToFormatExpected,
            KernelVersion kernelVersion) {
        softly.assertThat(kernelToFormatActual.apply(kernelVersion))
                .as("%s supported block format version for %s", descriptor, kernelVersion)
                .isEqualTo(kernelToFormatExpected.apply(kernelVersion));
    }

    private void softlyAssertThatKernelVersionsAreSequentialAndExtremeIsConsistent(
            String descriptor,
            Function<KernelVersion, BlockFormatVersion> kernelToFormat,
            Function<BlockFormatVersion, KernelVersion> formatToKernel,
            Function<RichIterable<KernelVersion>, KernelVersion> aggregator,
            Function<OrderedIterable<KernelVersion>, KernelVersion> initialKernelVersionFrom) {

        final var allKernelVersions = SortedSets.immutable.ofAll(KernelVersion.VERSIONS);
        final var formatToKernelVersions = allKernelVersions.groupBy(kernelToFormat::apply);

        formatToKernelVersions.forEachKeyMultiValues(
                (formatVersion, kernelVersions) -> softly.assertThat(allKernelVersions.castToSortedSet())
                        .as("kernel versions with the %s support for %s, are sequential", descriptor, formatVersion)
                        .containsSequence(kernelVersions));

        formatToKernelVersions
                .keyMultiValuePairsView()
                .aggregateBy(
                        Pair::getOne,
                        () -> initialKernelVersionFrom.apply(allKernelVersions),
                        (formatVersion, pair) -> aggregator.apply(pair.getTwo()))
                .reject((formatVersion, kernelVersion) -> formatVersion == BlockFormatVersion.UNKNOWN)
                .forEachKeyValue(
                        (formatVersion, kernelVersion) -> softly.assertThat(formatToKernel.apply(formatVersion))
                                .as("%s kernel version for %s", descriptor, formatVersion)
                                .isEqualTo(kernelVersion));
    }

    // Below are effectively reimplementations of methods in BlockFormatVersion;
    // however, they explicitly use all versions of the KernelVersion to ensure expected behaviour
    // in BlockFormatVersion implemented methods, with a compile time check to ensure these are updated.

    // BlockFormatVersion::earliestSupportedVersion
    private static BlockFormatVersion earliestSupportedFormatVersion(KernelVersion kernelVersion) {
        return switch (kernelVersion) {
            // NO DEFAULT, be explicit, enforces compile time exhaustion
            case V4_0, V4_2, V4_3_D4, V4_4, V5_0, V5_7, V5_8, V5_9, V5_10, V5_11, V5_12, V5_13 ->
                BlockFormatVersion.UNKNOWN; // unsupported
            case V5_14,
                    V5_15,
                    V5_18,
                    V5_19,
                    V5_20,
                    V5_22,
                    V5_23,
                    V5_25,
                    V2025_04,
                    V2025_05,
                    V2025_07,
                    V2025_08,
                    V2025_09,
                    V2025_10,
                    V2025_11,
                    V2026_01,
                    V2026_02,
                    V2026_06,
                    V2026_07,
                    V2026_08,
                    V2026_10,
                    V2026_11,
                    GLORIOUS_FUTURE -> BlockFormatVersion.V1;
        };
    }

    // BlockFormatVersion::latestSupportedVersion
    private static BlockFormatVersion latestSupportedFormatVersion(KernelVersion kernelVersion) {
        return switch (kernelVersion) {
            // NO DEFAULT, be explicit, enforces compile time exhaustion
            case V4_0, V4_2, V4_3_D4, V4_4, V5_0, V5_7, V5_8, V5_9, V5_10, V5_11, V5_12, V5_13 ->
                BlockFormatVersion.UNKNOWN; // unsupported
            case V5_14,
                    V5_15,
                    V5_18,
                    V5_19,
                    V5_20,
                    V5_22,
                    V5_23,
                    V5_25,
                    V2025_04,
                    V2025_05,
                    V2025_07,
                    V2025_08,
                    V2025_09,
                    V2025_10,
                    V2025_11,
                    V2026_01,
                    V2026_02,
                    V2026_06,
                    V2026_07,
                    V2026_08,
                    V2026_10,
                    V2026_11,
                    GLORIOUS_FUTURE -> BlockFormatVersion.V1;
        };
    }

    // Below are effective transposition of earliest/latest;
    // these mappings are not used, thus not implemented in BlockFormatVersion.
    // Sometimes this mapping is easier to think in and should be consistent.
    // These help test the logics of the implementation.

    private static KernelVersion earliestKernelVersionSupporting(BlockFormatVersion formatVersion) {
        return switch (formatVersion) {
            // NO DEFAULT, be explicit, enforces compile time exhaustion
            case UNKNOWN -> null;
            case V1 -> KernelVersion.VERSION_BLOCKFORMAT_INTRODUCED;
            case GLORIOUS_FUTURE -> KernelVersion.GLORIOUS_FUTURE;
        };
    }

    private static KernelVersion latestKernelVersionSupporting(BlockFormatVersion formatVersion) {
        return switch (formatVersion) {
            // NO DEFAULT, be explicit, enforces compile time exhaustion
            case UNKNOWN -> null;
            case V1, GLORIOUS_FUTURE -> KernelVersion.GLORIOUS_FUTURE;
        };
    }
}
