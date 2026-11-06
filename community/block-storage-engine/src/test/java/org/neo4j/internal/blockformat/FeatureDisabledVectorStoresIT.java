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

import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.kernel.KernelVersion;

class FeatureDisabledVectorStoresIT extends AbstractBlockStorageEngineTest {
    @Override
    protected BlockStorageEngineForTest.Builder customizeStorageEngineBuilder(
            BlockStorageEngineForTest.Builder builder) {
        return builder.with(Config.newBuilder()
                // This version does not have vectors support
                .set(GraphDatabaseInternalSettings.latest_kernel_version, KernelVersion.V2025_05.version())
                .build());
    }

    @Test
    void shouldNotCreateVectorStoresStoreFiles() {
        assertThat(storageEngine.stores().databaseLayout.vectorStoresStore().exists(fs))
                .isFalse();
    }
}
