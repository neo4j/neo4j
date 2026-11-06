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

import static java.util.Objects.requireNonNull;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.function.ThrowingConsumer;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.util.VisibleForTesting;

public class ImportFilesDataManager {

    private static final String RELATIONSHIPS_IDS = "rel-ids";

    private static final String RELATIONSHIPS_FOR_LATER = "rels-for-later";

    private static final String NODE_MARKERS = "node-markers";

    private static final String NODE_TO_INPUT = "node-to-input";

    private static final String NODE_INPUT_STRINGS = "node-input-strings";

    private final FileSystemAbstraction fileSystem;
    private final Path temporaryArea;
    private final ThrowingConsumer<Path, IOException> cleaner;

    private ImportFilesDataManager(
            FileSystemAbstraction fileSystem, Path temporaryArea, ThrowingConsumer<Path, IOException> cleaner) {
        this.fileSystem = fileSystem;
        this.temporaryArea = temporaryArea;
        this.cleaner = cleaner;
    }

    public static ImportFilesDataManager create(
            FileSystemAbstraction fileSystem,
            Configuration importConfiguration,
            BlockDatabaseLayout databaseLayout,
            boolean deleteOnExit)
            throws UncheckedIOException {
        var temporaryArea = importConfiguration.tempDirectory(databaseLayout.databaseDirectory());
        try {
            fileSystem.mkdirs(temporaryArea);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new ImportFilesDataManager(fileSystem, temporaryArea, path -> {
            if (deleteOnExit) {
                fileSystem.deleteRecursively(temporaryArea);
            }
        });
    }

    @VisibleForTesting
    public static ImportFilesDataManager create(FileSystemAbstraction fileSystem, Path directory)
            throws UncheckedIOException {
        return new ImportFilesDataManager(fileSystem, directory, path -> {});
    }

    public FileSystemAbstraction fileSystem() {
        return fileSystem;
    }

    public Path baseDirectory() {
        return temporaryArea;
    }

    public Path relationshipsIdsDirectory() throws IOException {
        var path = temporaryArea.resolve(RELATIONSHIPS_IDS);
        fileSystem.mkdirs(path);
        return path;
    }

    public Path nodeToInput() {
        return temporaryArea.resolve(NODE_TO_INPUT);
    }

    public Path nodeInputStrings() {
        return temporaryArea.resolve(NODE_INPUT_STRINGS);
    }

    public Path nodeMarker(int range) {
        return temporaryArea.resolve("%s-%d".formatted(NODE_MARKERS, range));
    }

    public Path relationshipsIRForRange(RangedFileType type, int rangeIx) {
        return switch (requireNonNull(type)) {
            case RELATIONSHIPS_INITIAL -> forLater(rangeIx, "initial");
            case RELATIONSHIPS_FINAL -> forLater(rangeIx, "final");
            case DENSE_RELATIONSHIPS -> forLater(rangeIx, "dense");
            case RELATIONSHIPS_PROPERTIES -> forLater(rangeIx, "properties");
        };
    }

    public Path pathForLargeValues() {
        return temporaryArea.resolve("%s-large".formatted(RELATIONSHIPS_FOR_LATER));
    }

    public enum RangedFileType {
        RELATIONSHIPS_INITIAL,
        RELATIONSHIPS_FINAL,
        DENSE_RELATIONSHIPS,
        RELATIONSHIPS_PROPERTIES
    }

    public void deleteTemporaryArea() throws IOException {
        cleaner.accept(temporaryArea);
    }

    private Path forLater(int rangeIx, String suffix) {
        return temporaryArea.resolve("%s-range-%d-%s".formatted(RELATIONSHIPS_FOR_LATER, rangeIx, suffix));
    }
}
