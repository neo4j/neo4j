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

import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;

import java.io.IOException;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@EphemeralPageCacheExtension
@ExtendWith(LifeExtension.class)
class StoresRecordSizesTest {
    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private LifeSupport life;

    private Stores stores;

    void openStores(Function<Stores.Builder, Stores.Builder> customization) throws IOException {
        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        stores = customization
                .apply(blockStoresForLatestKernelVersion(directory.getFileSystem(), layout, pageCache))
                .build();
        life.add(stores);
    }

    @Test
    void shouldDefaultToFullSizedX1Records() throws IOException {
        // when
        openStores(identity());

        // then
        assertThat(stores.recordSizes.x1NodeRecordUnitSize).isEqualTo(64);
        assertThat(stores.recordSizes.x1RelationshipsRecordUnitSize).isEqualTo(64);
        assertThat(stores.recordSizes.relationshipTypeBloomFilterNumLongs).isEqualTo(7);
    }

    @Test
    void shouldAllowSpecifySmallerX1Sizes() throws IOException {
        // when
        openStores(builder -> builder.with(new Stores.BaseRecordUnitSizes(9, 56)));

        // then
        assertThat(stores.recordSizes.x1NodeRecordUnitSize).isEqualTo(9);
        assertThat(stores.recordSizes.x1RelationshipsRecordUnitSize).isEqualTo(56);
        assertThat(stores.recordSizes.relationshipTypeBloomFilterNumLongs).isEqualTo(6);
    }
}
