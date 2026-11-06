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

import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.layout.block.BlockDatabaseExistMarker;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
class BlockDatabaseLayoutTest {
    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    private BlockDatabaseLayout layout;

    @BeforeEach
    void setUp() {
        layout = BlockDatabaseLayout.of(
                Neo4jLayout.of(directory.homePath()), GraphDatabaseSettings.DEFAULT_DATABASE_NAME);
    }

    @Test
    void metadataStoreIsExistenceMarker() {
        assertThat(layout.metadataStore().storeBaseFileName().toString())
                .isEqualTo(layout.pathForExistsMarker().getFileName().toString())
                .isEqualTo(BlockDatabaseFile.EXISTS_MARKER.getName())
                .isEqualTo(BlockDatabaseExistMarker.NAME);
    }

    @Test
    void subBlockFormatsShouldNotBeDetectedAsPlainBlock() throws IOException {
        // Given
        var neo4jLayout = Neo4jLayout.ofFlat(directory.homePath());
        BlockStorageEngineFactory blockSef = new BlockStorageEngineFactory();
        var subLayout = new TestSubBlockLayout(neo4jLayout, "neo");
        fs.mkdirs(subLayout.databaseDirectory());

        // Then
        assertThat(blockSef.formatSpecificDatabaseLayout(subLayout))
                .isNotInstanceOf(TestSubBlockLayout.class)
                .isExactlyInstanceOf(BlockDatabaseLayout.class);

        // When
        fs.write(subLayout.pathForExistsMarker()).close();

        // Then
        assertThat(blockSef.storageExists(fs, subLayout)).isFalse();
    }

    static class TestSubBlockLayout extends BlockDatabaseLayout {
        protected TestSubBlockLayout(Neo4jLayout neo4jLayout, String databaseName) {
            super(neo4jLayout, databaseName);
        }

        @Override
        public Path pathForExistsMarker() {
            return super.pathForExistsMarker().getParent().resolve("foo");
        }
    }
}
