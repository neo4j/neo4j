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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.importer.ImportFilesDataManager.RangedFileType;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
class ImportFilesDataManagerTest {

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldCreateFilesAndCleanThemOnExplicitDeleteIfRequired(boolean deleteOnExit) throws IOException {
        var baseDir = directory.homePath();
        var tempDir = baseDir.resolve("temp");

        var filesDataManager = ImportFilesDataManager.create(
                fs, Configuration.DEFAULT, BlockDatabaseLayout.ofFlat(baseDir), deleteOnExit);
        assertThat(tempDir).exists();

        writeSomething(filesDataManager.pathForLargeValues());
        writeSomething(filesDataManager.relationshipsIdsDirectory().resolve("stuff"));
        writeSomething(filesDataManager.nodeToInput());
        writeSomething(filesDataManager.nodeInputStrings());
        writeSomething(filesDataManager.nodeMarker(1));
        writeSomething(filesDataManager.nodeMarker(2));
        writeSomething(filesDataManager.relationshipsIRForRange(RangedFileType.RELATIONSHIPS_INITIAL, 0));
        writeSomething(filesDataManager.relationshipsIRForRange(RangedFileType.RELATIONSHIPS_INITIAL, 1));
        writeSomething(filesDataManager.relationshipsIRForRange(RangedFileType.RELATIONSHIPS_FINAL, 0));
        writeSomething(filesDataManager.relationshipsIRForRange(RangedFileType.RELATIONSHIPS_FINAL, 1));

        assertThat(fs.listFiles(tempDir))
                .as("Each call to writeSomething should create a file")
                .hasSize(10);

        filesDataManager.deleteTemporaryArea();

        if (deleteOnExit) {
            assertThat(tempDir).doesNotExist();
        } else {
            assertThat(tempDir).exists();
            assertThat(fs.listFiles(tempDir)).as("Each file should be retained").hasSize(10);
        }
    }

    private void writeSomething(Path path) throws IOException {
        try (var output = fs.openAsOutputStream(path, false)) {
            output.write(13);
            output.write(42);
            output.write(69);
        }
    }
}
