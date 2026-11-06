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
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.indexed.IndexedIdGenerator;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.logging.AssertableLogProvider;
import org.neo4j.logging.LogAssertions;
import org.neo4j.storageengine.api.StorageFileSelection;

public class StoresIT extends AbstractBlockStorageEngineTest {

    private final AssertableLogProvider logProvider = new AssertableLogProvider();

    @Override
    protected BlockStorageEngineForTest.Builder customizeStorageEngineBuilder(
            BlockStorageEngineForTest.Builder builder) {
        return builder.with(logProvider);
    }

    @AfterEach
    protected void resetLogger() {
        logProvider.clear();
    }

    @Test
    void idGeneratorsShouldIncludeVectorIdGenerators() {
        storageEngine.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);
        storageEngine.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER64, 32);

        var idGens = new ArrayList<IdGenerator>();
        idGeneratorFactory.visit(idGens::add);

        assertThat(idGens.stream()
                        .map(IndexedIdGenerator.class::cast)
                        .flatMap(generator -> generator.storeFile().allSegments(fs).stream()))
                .contains(idFile(Vector.CoordinateType.FLOAT32, 1024), idFile(Vector.CoordinateType.INTEGER64, 32));
    }

    @Test
    void checkpointingStorageEngineCheckpointsVectorStores() throws IOException {
        storageEngine.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);

        storageEngine.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, CursorContext.NULL_CONTEXT);

        // Not really asserting on the checkpointing, just on the logs
        final var f32Log = "Checkpointing %s"
                .formatted(storeFile(Vector.CoordinateType.FLOAT32, 1024)
                        .getFileName()
                        .toString());
        final var vectorsStoreLog = "Checkpointing %s"
                .formatted(storageEngine
                        .stores()
                        .databaseLayout
                        .vectorStoresStore()
                        .storeBaseFileName()
                        .toString());
        LogAssertions.assertThat(logProvider).containsMessages(f32Log, vectorsStoreLog);
    }

    @Test
    void addStoresToFileListingsShouldAddVectorStores() {
        storageEngine.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);

        var list = storageEngine.stores().listStorageFiles(new StorageFileSelection(true, true, false));

        assertThat(list)
                .contains(
                        storeFile(Vector.CoordinateType.FLOAT32, 1024),
                        storageEngine
                                .stores()
                                .databaseLayout
                                .vectorStoresStore()
                                .baseSegment());
    }

    @Test
    void addIdFilesToFileListingsShouldAddVectorIdFiles() {
        storageEngine.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);

        var list = storageEngine.stores().listStorageFiles(new StorageFileSelection(false, false, true));

        assertThat(list).contains(idFile(Vector.CoordinateType.FLOAT32, 1024));
    }

    @Test
    void shouldExcludeRecoverableFilesFromFileListingIfRequest() {
        // given
        var all = storageEngine.stores().listStorageFiles(new StorageFileSelection(true, true, false, true));
        var mandatory = storageEngine.stores().listStorageFiles(new StorageFileSelection(true, true, false, false));

        // then
        assertThat(all.size()).isGreaterThan(mandatory.size());
        assertThat(all).containsAll(mandatory);
        assertThat(mandatory)
                .doesNotContain(
                        storageEngine.stores().databaseLayout.countStore().baseSegment());
        assertThat(mandatory)
                .doesNotContain(storageEngine
                        .stores()
                        .databaseLayout
                        .relationshipDegreeStore()
                        .baseSegment());
    }

    private Path storeFile(Vector.CoordinateType coordinateType, int dimensions) {
        BlockDatabaseLayout databaseLayout = storageEngine.stores().databaseLayout;
        final var storeFile = new VectorFile(coordinateType, dimensions);
        return databaseLayout.file(storeFile).baseSegment();
    }

    private Path idFile(Vector.CoordinateType coordinateType, int dimensions) {
        BlockDatabaseLayout databaseLayout = storageEngine.stores().databaseLayout;
        final var storeFile = new VectorFile(coordinateType, dimensions);
        //noinspection OptionalGetWithoutIsPresent
        return databaseLayout.idFile(storeFile).get().baseSegment();
    }
}
