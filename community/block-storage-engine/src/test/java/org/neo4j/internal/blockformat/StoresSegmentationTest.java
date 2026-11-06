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
import static org.neo4j.configuration.GraphDatabaseInternalSettings.store_segment_size;
import static org.neo4j.io.ByteUnit.mebiBytes;

import java.io.IOException;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions.SegmentedOpenOption;
import org.neo4j.kernel.lifecycle.Lifespan;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
class StoresSegmentationTest {
    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    private BlockDatabaseLayout layout;

    @BeforeEach
    void setUp() {
        layout = BlockDatabaseLayout.ofFlat(directory.directory("db"));
    }

    @Test
    void keepCreationSegmentSizeRegardlessOfConfiguredValue() throws IOException {
        long creationSegmentSize = mebiBytes(16);
        var segmentedOption = new SegmentedOpenOption(creationSegmentSize / pageCache.pageSize());

        withStores(
                Config.defaults(store_segment_size, creationSegmentSize),
                stores -> assertThat(stores.openOptions).contains(segmentedOption));

        withStores(Config.defaults(), stores -> assertThat(stores.openOptions).contains(segmentedOption));

        withStores(
                Config.defaults(store_segment_size, mebiBytes(32)),
                stores -> assertThat(stores.openOptions).contains(segmentedOption));
    }

    @Test
    void stayUnsegmentedWhenSegmentationConfiguredAfterCreation() throws IOException {
        withStores(
                Config.defaults(),
                stores -> assertThat(stores.openOptions).noneMatch(SegmentedOpenOption.class::isInstance));

        withStores(
                Config.defaults(store_segment_size, mebiBytes(16)),
                stores -> assertThat(stores.openOptions).noneMatch(SegmentedOpenOption.class::isInstance));
    }

    private void withStores(Config config, Consumer<Stores> assertions) throws IOException {
        try (var life = new Lifespan()) {
            var stores = StoreTestUtilities.blockStoresForLatestKernelVersion(fs, layout, pageCache)
                    .with(config)
                    .build();
            life.add(stores);
            life.start();
            assertions.accept(stores);
        }
    }
}
