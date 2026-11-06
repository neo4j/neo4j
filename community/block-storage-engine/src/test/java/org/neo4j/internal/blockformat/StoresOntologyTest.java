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
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;

import org.junit.jupiter.api.Test;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.lifecycle.Lifespan;
import org.neo4j.storageengine.api.StorageFileSelection;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@EphemeralPageCacheExtension
class StoresOntologyTest {
    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    @Inject
    private PageCache pageCache;

    @Test
    void shouldNameFileBlockOntologyDb() {
        var layout = BlockDatabaseLayout.ofFlat(directory.directory("store"));
        assertThat(layout.ontologyStore().baseSegment().getFileName().toString())
                .isEqualTo("block.ontology.db");
        assertThat(layout.idFile(BlockDatabaseFile.ONTOLOGY_STORE)).isEmpty();
    }

    @Test
    void shouldOpenOntologyAndListFileOnlyWhenPresent() throws Exception {
        var layout = BlockDatabaseLayout.ofFlat(directory.directory("store"));
        var ontologyFile = layout.ontologyStore().baseSegment();
        var replayable = new StorageFileSelection(false, true, false);
        var atomic = new StorageFileSelection(true, false, false);

        try (var stores =
                        blockStoresForLatestKernelVersion(fs, layout, pageCache).build();
                var ignored = new Lifespan(stores)) {
            assertThat(stores.ontology.get()).isNull();
            assertThat(stores.listStorageFiles(replayable)).doesNotContain(ontologyFile);

            stores.ontology.write("value");
            assertThat(stores.listStorageFiles(replayable)).contains(ontologyFile);
            assertThat(stores.listStorageFiles(atomic)).doesNotContain(ontologyFile);
        }

        try (var reopened =
                        blockStoresForLatestKernelVersion(fs, layout, pageCache).build();
                var ignored = new Lifespan(reopened)) {
            assertThat(reopened.ontology.get()).isEqualTo("value");
        }
    }
}
