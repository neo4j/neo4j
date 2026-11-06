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
package org.neo4j.configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.dense_relationships_store_root_cache_size;
import static org.neo4j.io.ByteUnit.mebiBytes;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomExtension;

@ExtendWith(RandomExtension.class)
class BlockStorageSettingsTest {
    @Inject
    private RandomSupport random;

    @Test
    void denseRelationshipsStoreRootCacheSizeDefault() {
        Config config = Config.newBuilder().build();
        assertThat(config.get(dense_relationships_store_root_cache_size))
                .isEqualTo((long) (Runtime.getRuntime().maxMemory() / 100D));
    }

    @Test
    void denseRelationshipsStoreRootCacheSizeAcceptsByteUnitString() {
        Config config = Config.newBuilder()
                .setRaw(Map.of(dense_relationships_store_root_cache_size.name(), "1m"))
                .build();
        assertThat(config.get(dense_relationships_store_root_cache_size)).isEqualTo(mebiBytes(1));
    }

    @Test
    void denseRelationshipsStoreRootCacheSizeAcceptsRawByteValue() {
        Config config = Config.newBuilder()
                .setRaw(Map.of(dense_relationships_store_root_cache_size.name(), "20480"))
                .build();
        assertThat(config.get(dense_relationships_store_root_cache_size)).isEqualTo(20480L);
    }

    @Test
    void denseRelationshipsStoreRootCacheSizeSilentlyCapsValuesBelowMinimum() {
        // given
        long belowMin = 500;
        Config config = Config.newBuilder()
                .setRaw(Map.of(dense_relationships_store_root_cache_size.name(), String.valueOf(belowMin)))
                .build();

        // then
        assertThat(config.get(dense_relationships_store_root_cache_size)).isGreaterThan(belowMin);
    }

    @Test
    void denseRelationshipsStoreRootCacheSizeSilentlyCapsValuesAboveMaximum() {
        // given
        long aboveMax = Runtime.getRuntime().maxMemory();
        Config config = Config.newBuilder()
                .setRaw(Map.of(dense_relationships_store_root_cache_size.name(), Long.toString(aboveMax)))
                .build();

        // then
        assertThat(config.get(dense_relationships_store_root_cache_size))
                .isEqualTo(Runtime.getRuntime().maxMemory() / 10);
    }

    @ParameterizedTest
    @ValueSource(strings = {"10%", "1%", "0.1%"})
    void denseRelationshipsStoreRootCacheSizeAcceptsPercentageOfHeapByteUnitString(String percentageString) {
        // given
        String settingValue = percentageString;
        if (random.nextBoolean()) {
            settingValue = " " + settingValue;
        }
        if (random.nextBoolean()) {
            settingValue = settingValue + " ";
        }

        // when
        Config config = Config.newBuilder()
                .setRaw(Map.of(dense_relationships_store_root_cache_size.name(), settingValue))
                .build();

        // then
        long expected = (long) (Double.parseDouble(percentageString.substring(0, percentageString.length() - 1))
                * Runtime.getRuntime().maxMemory()
                / 100D);
        assertThat(config.get(dense_relationships_store_root_cache_size)).isEqualTo(expected);
    }

    @Test
    void denseRelationshipsStoreRootCacheSizeAcceptsAutoByteUnitString() {
        Config config = Config.newBuilder()
                .setRaw(Map.of(dense_relationships_store_root_cache_size.name(), "auto"))
                .build();
        assertThat(config.get(dense_relationships_store_root_cache_size))
                .isEqualTo((long) (Runtime.getRuntime().maxMemory() / 100D));
    }
}
