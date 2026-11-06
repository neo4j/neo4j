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
package org.neo4j.internal.blockformat.importer;

import static java.lang.Math.ceilDiv;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.io.ByteUnit.gibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;

import java.util.List;
import java.util.function.ToIntFunction;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.internal.batchimport.cache.idmapping.string.EncodingIdMapper;

class OffHeapImportSettingsTest {
    /**
     * The settings the search gives up, ordered from the outermost loop inwards. The calculated settings are the
     * greatest ones that fit the off-heap budget, where greater is defined by this order of importance, so a
     * setting may only shrink when more memory is available if a setting further out absorbed that memory.
     */
    private static final List<SearchStep> SEARCH_ORDER = List.of(
            new SearchStep("nodesPerRange", OffHeapImportSettings::nodesPerRange),
            new SearchStep("workers", OffHeapImportSettings::workers),
            new SearchStep("irBufferSize", OffHeapImportSettings::irBufferSize),
            new SearchStep("irPropertiesBufferSize", OffHeapImportSettings::irPropertiesBufferSize),
            new SearchStep("maxIrPropertiesBuffers", OffHeapImportSettings::maxIrPropertiesBuffers));

    @Test
    void saneOffHeapMemoryProvided() {
        var estimates = estimates(1_000_000_000L, 10_000_000_000L);

        long rubbishMemory = 666;
        assertThatThrownBy(() -> OffHeapImportSettings.offHeapImportSettingsPrediction(estimates, rubbishMemory, 16))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll(
                        "Unable to calculate the node ID ranges with the provided off-heap",
                        String.valueOf(rubbishMemory));
        assertThatThrownBy(() -> OffHeapImportSettings.offHeapImportSettings(
                        estimates.numberOfNodes(),
                        estimates.numberOfRelationships(),
                        estimates.sizeOfRelationshipProperties(),
                        rubbishMemory,
                        16,
                        1024))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll(
                        "Unable to calculate the node ID ranges with the provided off-heap",
                        String.valueOf(rubbishMemory));
    }

    @Test
    void singleRange() {
        long g1 = gibiBytes(1);

        assertThat(OffHeapImportSettings.isSingleRangePossible(estimates(-1, -1)))
                .isTrue();
        assertThat(OffHeapImportSettings.isSingleRangePossible(estimates(0, 0))).isTrue();
        assertThat(OffHeapImportSettings.isSingleRangePossible(estimates(1, 1))).isTrue();
        assertThat(OffHeapImportSettings.isSingleRangePossible(estimates(1000, 2000)))
                .isTrue();
        assertThat(OffHeapImportSettings.isSingleRangePossible(estimates(g1 / 64, g1 / 128)))
                .isTrue();
        assertThat(OffHeapImportSettings.isSingleRangePossible(estimates(g1 / 32, g1 / 64)))
                .isFalse();
    }

    @Test
    void singleWorkerShouldBeAbleToDoSmallImport() {
        var estimates = estimates(1000L, 2000L);
        var settings = OffHeapImportSettings.offHeapImportSettingsPrediction(estimates, gibiBytes(64), 1);
        assertThat(settings).isNotNull();
        assertThat(settings.workers()).isOne();
        assertThat(settings.totalOffHeap()).isLessThanOrEqualTo(gibiBytes(64));
    }

    /* Birk import benchmark dataset as of 2026-08-03 */
    @Test
    void birkImportSettings() {
        int workers = 64;
        var birkEstimates = estimates(2_000_000_000L, 8_000_000_000L);
        var birkIdMapper = EncodingIdMapper.estimateMemory(birkEstimates.numberOfNodes(), 1);

        long g30 = gibiBytes(30);
        long g80 = gibiBytes(80);
        long g120 = gibiBytes(120);
        long g200 = gibiBytes(200);

        var settings30g =
                OffHeapImportSettings.offHeapImportSettingsPrediction(birkEstimates, g30 - birkIdMapper, workers);
        assertThat(settings30g).isNotNull();
        assertThat(settings30g.workers())
                .as("A very memory restricted import would have to reduce concurrency")
                .isLessThan(workers);

        var settings80g =
                OffHeapImportSettings.offHeapImportSettingsPrediction(birkEstimates, g80 - birkIdMapper, workers);
        assertThat(settings80g).isNotNull();
        assertThat(settings80g.workers()).isEqualTo(workers);

        var settings120g =
                OffHeapImportSettings.offHeapImportSettingsPrediction(birkEstimates, g120 - birkIdMapper, workers);
        assertThat(settings120g).isNotNull();
        assertThat(settings80g.irBufferSize())
                .as("A more memory restricted import would have to reduce the total IR size")
                .isLessThan(settings120g.irBufferSize());
        assertThat(settings80g.maxIrPropertiesBuffers())
                .as("A more memory restricted import would have to reduce the total IR properties size")
                .isLessThan(settings120g.maxIrPropertiesBuffers());

        var settings200g =
                OffHeapImportSettings.offHeapImportSettingsPrediction(birkEstimates, g200 - birkIdMapper, workers);
        assertThat(settings200g)
                .as("Allocating more memory wouldn't improve settings above the previously calculated ones")
                .isEqualTo(settings120g);

        // birk data is VERY dirty so high node ID is very different from estimate
        long nodeHighId = (long) (birkEstimates.numberOfNodes() * 0.8);
        var actualSettings100g = OffHeapImportSettings.offHeapImportSettings(
                nodeHighId,
                birkEstimates.numberOfRelationships(),
                birkEstimates.sizeOfRelationshipProperties(),
                g120,
                settings120g.workers(),
                settings120g.nodesPerRange());
        assertThat(actualSettings100g).isNotNull();
        assertThat(actualSettings100g.workers()).isEqualTo(settings120g.workers());
        assertThat(actualSettings100g.nodesPerRange()).isEqualTo(settings120g.nodesPerRange());
        assertThat(actualSettings100g.numberOfRanges()).isLessThan(settings120g.numberOfRanges());
        assertThat(actualSettings100g.pageCacheMemory()).isLessThan(settings120g.pageCacheMemory());
    }

    /* LDBC import benchmark dataset as of 2026-08-03 */
    @Test
    void ldbcImportSettings() {
        int workers = 64;
        var ldbcEstimates = estimates(2_702_496_410L, 18_094_004_256L);
        var ldbcIdMapper = EncodingIdMapper.estimateMemory(ldbcEstimates.numberOfNodes(), 10);

        long g140 = gibiBytes(140);
        long g200 = gibiBytes(200);

        var settings140g =
                OffHeapImportSettings.offHeapImportSettingsPrediction(ldbcEstimates, g140 - ldbcIdMapper, workers);
        assertThat(settings140g).isNotNull();

        var settings200g =
                OffHeapImportSettings.offHeapImportSettingsPrediction(ldbcEstimates, g200 - ldbcIdMapper, workers);
        assertThat(settings200g).isNotNull();
        assertThat(settings140g.maxIrPropertiesBuffers())
                .as("More memory means more space for properties buffers")
                .isLessThan(settings200g.maxIrPropertiesBuffers());

        var settingsMax = OffHeapImportSettings.offHeapImportSettingsPrediction(
                ldbcEstimates, Long.MAX_VALUE - ldbcIdMapper, workers);
        assertThat(settingsMax)
                .as("Allocating more memory wouldn't improve settings above the previously calculated ones")
                .isEqualTo(settings200g);
    }

    @ParameterizedTest
    @MethodSource("scenarios")
    void settingsShouldSatisfyTheirOwnContract(Scenario scenario) {
        var settings = OffHeapImportSettings.offHeapImportSettingsPrediction(
                scenario.estimates(), scenario.offHeap(), scenario.numWorkers());

        assertThat(settings.totalOffHeap())
                .as("Settings must fit within the budget they were sized for")
                .isLessThanOrEqualTo(scenario.offHeap());
        assertThat(settings.workers()).isBetween(1, scenario.numWorkers());
        assertThat(settings.numberOfRanges())
                .as("The ranges must cover the node space exactly once")
                .isEqualTo(toIntExact(ceilDiv(scenario.estimates().numberOfNodes(), settings.nodesPerRange())));
        assertThat(settings.pageCacheMemory() % settings.workers())
                .as("The page cache is reserved per worker")
                .isZero();
        assertThat(settings.pageCacheMemory() / settings.workers()).isGreaterThanOrEqualTo(mebiBytes(1));
    }

    @ParameterizedTest
    @MethodSource("scenarios")
    void budgetShouldBeSpentDownToTheByte(Scenario scenario) {
        var settings = OffHeapImportSettings.offHeapImportSettingsPrediction(
                scenario.estimates(), scenario.offHeap(), scenario.numWorkers());

        assertThat(OffHeapImportSettings.offHeapImportSettingsPrediction(
                                scenario.estimates(), settings.totalOffHeap() - 1, scenario.numWorkers())
                        .totalOffHeap())
                .as("A budget one byte short of the total must force a cheaper configuration")
                .isLessThan(settings.totalOffHeap());
    }

    @ParameterizedTest
    @MethodSource("sweeps")
    void moreMemoryShouldNeverProduceWorseSettings(Sweep sweep) {
        OffHeapImportSettings previous = null;
        for (long offHeap = sweep.from(); offHeap <= sweep.to(); offHeap += sweep.step()) {
            var settings = OffHeapImportSettings.offHeapImportSettingsPrediction(
                    sweep.estimates(), offHeap, sweep.numWorkers());
            if (previous != null) {
                assertNoSettingShrankUncompensated(previous, settings);
                assertThat(settings.nodesPerRange())
                        .as("The outermost setting of the search can never be given up for more memory")
                        .isGreaterThanOrEqualTo(previous.nodesPerRange());
                assertThat(settings.totalOffHeap()).isGreaterThanOrEqualTo(previous.totalOffHeap());
            }
            previous = settings;
        }
    }

    @ParameterizedTest
    @MethodSource("scenarios")
    void predictionShouldMatchTheDirectCalculationAtTheRangeSizeItPicked(Scenario scenario) {
        var estimates = scenario.estimates();
        var predicted = OffHeapImportSettings.offHeapImportSettingsPrediction(
                estimates, scenario.offHeap(), scenario.numWorkers());

        assertThat(OffHeapImportSettings.offHeapImportSettings(
                        estimates.numberOfNodes(),
                        estimates.numberOfRelationships(),
                        estimates.sizeOfRelationshipProperties(),
                        scenario.offHeap(),
                        scenario.numWorkers(),
                        predicted.nodesPerRange()))
                .isEqualTo(predicted);
    }

    @Test
    void relationshipPropertiesSizeShouldOnlyAffectThePropertiesBuffers() {
        long nodes = 2_000_000_000L;
        long relationships = 8_000_000_000L;
        long offHeap = gibiBytes(100);
        int workers = 64;
        int nodesPerRange = 2 * 1024 * 1024;

        var withoutProperties =
                OffHeapImportSettings.offHeapImportSettings(nodes, relationships, 0, offHeap, workers, nodesPerRange);
        var withProperties = OffHeapImportSettings.offHeapImportSettings(
                nodes, relationships, 160_000_000_000L, offHeap, workers, nodesPerRange);
        var withManyProperties = OffHeapImportSettings.offHeapImportSettings(
                nodes, relationships, 320_000_000_000L, offHeap, workers, nodesPerRange);

        assertThat(withProperties.maxIrPropertiesBuffers())
                .as("More relationship properties need more buffers to track them")
                .isGreaterThan(withoutProperties.maxIrPropertiesBuffers());
        assertThat(withManyProperties.maxIrPropertiesBuffers()).isGreaterThan(withProperties.maxIrPropertiesBuffers());

        for (var settings : List.of(withProperties, withManyProperties)) {
            assertThat(settings)
                    .as("Only the properties buffers respond to the relationship properties size")
                    .usingRecursiveComparison()
                    .ignoringFields("maxIrPropertiesBuffers", "irTrackingPerRange", "totalOffHeap")
                    .isEqualTo(withoutProperties);
        }
    }

    private static void assertNoSettingShrankUncompensated(
            OffHeapImportSettings previous, OffHeapImportSettings settings) {
        for (int searchStepIndex = 0; searchStepIndex < SEARCH_ORDER.size(); searchStepIndex++) {
            var searchStep = SEARCH_ORDER.get(searchStepIndex);
            if (searchStep.of(settings) >= searchStep.of(previous)) {
                continue;
            }
            boolean absorbedFurtherOut = SEARCH_ORDER.subList(0, searchStepIndex).stream()
                    .anyMatch(outer -> outer.of(settings) > outer.of(previous));
            assertThat(absorbedFurtherOut)
                    .as(
                            "%s shrank from %d to %d given more memory, and no setting further out in the search grew "
                                    + "to absorb it: %s became %s",
                            searchStep.name(), searchStep.of(previous), searchStep.of(settings), previous, settings)
                    .isTrue();
        }
    }

    private static Stream<Scenario> scenarios() {
        var birk = estimates(2_000_000_000L, 8_000_000_000L);
        return Stream.of(
                new Scenario("tiny import on a single worker", estimates(1_000L, 2_000L), gibiBytes(64), 1),
                new Scenario("small import", estimates(1_000_000L, 10_000_000L), gibiBytes(4), 8),
                new Scenario("memory restricted import", birk, gibiBytes(30), 64),
                new Scenario("comfortable import", birk, gibiBytes(100), 64),
                new Scenario("import with more memory than it can use", birk, gibiBytes(1024), 64),
                new Scenario(
                        "relationship heavy import", estimates(2_702_496_410L, 18_094_004_256L), gibiBytes(100), 64));
    }

    private static Stream<Sweep> sweeps() {
        return Stream.of(
                new Sweep(
                        "birk",
                        estimates(2_000_000_000L, 8_000_000_000L),
                        gibiBytes(2),
                        gibiBytes(200),
                        gibiBytes(2),
                        64),
                new Sweep(
                        "ldbc",
                        estimates(2_702_496_410L, 18_094_004_256L),
                        gibiBytes(2),
                        gibiBytes(200),
                        gibiBytes(2),
                        64),
                new Sweep(
                        "birk under memory pressure",
                        estimates(2_000_000_000L, 8_000_000_000L),
                        mebiBytes(256),
                        gibiBytes(8),
                        mebiBytes(128),
                        64));
    }

    private static Estimates estimates(long nodes, long relationships) {
        return Estimates.knownEstimates(
                nodes, relationships, nodes, relationships, nodes * 20, relationships * 20, nodes, false, false);
    }

    private record Scenario(String name, Estimates estimates, long offHeap, int numWorkers) {
        @Override
        public String toString() {
            return name;
        }
    }

    private record Sweep(String name, Estimates estimates, long from, long to, long step, int numWorkers) {

        @Override
        public String toString() {
            return name;
        }
    }

    private record SearchStep(String name, ToIntFunction<OffHeapImportSettings> setting) {
        int of(OffHeapImportSettings settings) {
            return setting.applyAsInt(settings);
        }
    }
}
