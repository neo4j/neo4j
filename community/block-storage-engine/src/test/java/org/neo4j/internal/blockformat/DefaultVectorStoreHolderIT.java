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
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Set;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.mutable.MutableObject;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.indexed.IndexedIdGenerator;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.StorageFileSelection;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.StorageRelationshipScanCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;

class DefaultVectorStoreHolderIT extends AbstractBlockStorageEngineTest {
    private Stores stores;
    private DefaultVectorStoreHolder vectorStores;

    private Path vectorStoresStoreFile;
    private Path float64x4096File;
    private Path float64x4096IdFile;
    private Path float32x1024File;
    private Path float32x1024IdFile;
    private Path int64x32File;
    private Path int64x32IdFile;
    private Path int8x256File;
    private Path int8x256IdFile;

    @BeforeEach
    void setupConstants() {
        stores = storageEngine.stores();
        vectorStores = assertThat(stores.vectorStores)
                .asInstanceOf(InstanceOfAssertFactories.type(DefaultVectorStoreHolder.class))
                .actual();

        vectorStoresStoreFile = stores.databaseLayout.vectorStoresStore().baseSegment();
        float64x4096File = storeFile(Vector.CoordinateType.FLOAT64, 4096);
        float64x4096IdFile = idFile(Vector.CoordinateType.FLOAT64, 4096);
        float32x1024File = storeFile(Vector.CoordinateType.FLOAT32, 1024);
        float32x1024IdFile = idFile(Vector.CoordinateType.FLOAT32, 1024);
        int64x32File = storeFile(Vector.CoordinateType.INTEGER64, 32);
        int64x32IdFile = idFile(Vector.CoordinateType.INTEGER64, 32);
        int8x256File = storeFile(Vector.CoordinateType.INTEGER8, 256);
        int8x256IdFile = idFile(Vector.CoordinateType.INTEGER8, 256);
    }

    @Test
    void shouldCreateStoreFilesWhenCreatingANewStore() {
        assertThat(fs.fileExists(vectorStoresStoreFile)).isTrue();
        assertThat(fs.fileExists(float64x4096File)).isFalse();
        assertThat(fs.fileExists(float64x4096IdFile)).isFalse();
        assertThat(fs.fileExists(float32x1024File)).isFalse();
        assertThat(fs.fileExists(float32x1024IdFile)).isFalse();
        assertThat(fs.fileExists(int64x32File)).isFalse();
        assertThat(fs.fileExists(int64x32IdFile)).isFalse();
        assertThat(fs.fileExists(int8x256File)).isFalse();
        assertThat(fs.fileExists(int8x256IdFile)).isFalse();

        vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);
        vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER64, 32);

        assertThat(fs.fileExists(vectorStoresStoreFile)).isTrue();
        assertThat(fs.fileExists(float64x4096File)).isFalse();
        assertThat(fs.fileExists(float64x4096IdFile)).isFalse();
        assertThat(fs.fileExists(float32x1024File)).isTrue();
        assertThat(fs.fileExists(float32x1024IdFile)).isTrue();
        assertThat(fs.fileExists(int64x32File)).isTrue();
        assertThat(fs.fileExists(int64x32IdFile)).isTrue();
        assertThat(fs.fileExists(int8x256File)).isFalse();
        assertThat(fs.fileExists(int8x256IdFile)).isFalse();
    }

    @Test
    void shouldBeAbleToGetStoresAfterCreating() {
        vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);
        vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER64, 32);

        assertThatNoException().isThrownBy(() -> {
            vectorStores.get(Vector.CoordinateType.FLOAT32, 1024);
            vectorStores.get(Vector.CoordinateType.INTEGER64, 32);
        });
    }

    @Test
    void shouldNotBeAbleToGetNonExistingStores() {
        assertThatThrownBy(() -> vectorStores.get(Vector.CoordinateType.FLOAT32, 1024))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Vector store", "not found");
    }

    @Test
    void shouldOpenAllVectorStoresOnStartup() throws Exception {
        vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);
        vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER64, 33);
        vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER64, 34);
        // Also sneak in a new file directly
        fs.open(int64x32File, Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE));

        vectorStores.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        stop();
        start();

        assertThatNoException().isThrownBy(() -> {
            vectorStores.get(Vector.CoordinateType.FLOAT32, 1024);
            vectorStores.get(Vector.CoordinateType.INTEGER64, 33);
            vectorStores.get(Vector.CoordinateType.INTEGER64, 34);
        });

        assertThatThrownBy(() -> vectorStores.get(Vector.CoordinateType.INTEGER64, 32))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Vector store", "not found");
    }

    @Test
    void shouldFailToCreateStoreIfFileAlreadyExists() throws Exception {
        // Sneak in a new file directly
        fs.open(int64x32File, Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE));

        assertThatThrownBy(() -> vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER64, 32))
                .rootCause()
                .isInstanceOf(FileAlreadyExistsException.class);
    }

    @Test
    void shouldFailToStartVectorStoresIfFileDoesNotExist() throws Exception {
        vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);

        vectorStores.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        stop();
        fs.deleteFile(float32x1024File);

        assertThatThrownBy(() -> start()).rootCause().isInstanceOf(NoSuchFileException.class);
    }

    @Test
    void shouldFailToStartVectorStoresIfFileDoesNotExistWithTwoVectorStores() throws Exception {
        vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER8, 256);
        vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);

        vectorStores.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        stop();
        fs.deleteFile(float32x1024File);
        assertThatThrownBy(() -> start()).rootCause().isInstanceOf(NoSuchFileException.class);
    }

    @Test
    void shouldFailToOpenVectorStoreIfFileDoesNotExist() {
        assertThatThrownBy(() -> vectorStores.openVectorStore(Vector.CoordinateType.INTEGER8, 256))
                .isInstanceOf(NoSuchFileException.class);
    }

    @Test
    void idGeneratorsShouldIncludeAllIdGenerators() {
        // given
        vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);

        // when
        var idGens = new ArrayList<IdGenerator>();
        vectorStores.idGenerators(idGens::add);

        // then
        assertThat(idGens.stream()
                        .map(IndexedIdGenerator.class::cast)
                        .flatMap(generator -> generator.storeFile().allSegments(fs).stream()))
                .contains(float32x1024IdFile)
                .doesNotContain(int64x32IdFile);

        // and given
        vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER64, 32);

        // when
        idGens.clear();
        vectorStores.idGenerators(idGens::add);

        // then
        assertThat(idGens.stream()
                        .map(i -> (IndexedIdGenerator) i)
                        .flatMap(generator -> generator.storeFile().allSegments(fs).stream()))
                .contains(float32x1024IdFile, int64x32IdFile);
    }

    @Test
    void addStoresToFileListingsShouldAddVectorStores() {
        vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);

        var atomic = stores.listStorageFiles(new StorageFileSelection(true, false, false));
        var replayable = stores.listStorageFiles(new StorageFileSelection(false, true, false));

        assertThat(atomic).doesNotContain(float32x1024File).contains(vectorStoresStoreFile);
        assertThat(replayable).contains(float32x1024File).doesNotContain(vectorStoresStoreFile);
    }

    @Test
    void addIdFilesToFileListingShouldAddVectorIdFiles() {
        vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);

        var target = stores.listStorageFiles(new StorageFileSelection(false, false, true));

        assertThat(target).contains(float32x1024IdFile);
    }

    @Test
    void estimateAvailableReservedSpaceShouldSumReservedSpaceOfVectorStores() {
        var fStore = vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 1024);
        var iStore = vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER64, 32);

        // Allocate some IDs and free them again
        var id0 = fStore.idGenerator().nextId(NULL_CONTEXT);
        var id1 = fStore.idGenerator().nextId(NULL_CONTEXT);
        try (var marker = fStore.idGenerator().transactionalMarker(NULL_CONTEXT)) {
            marker.markUnallocated(id0);
            marker.markUnallocated(id1);
        }
        var id2 = iStore.idGenerator().nextId(NULL_CONTEXT);
        try (var marker = iStore.idGenerator().transactionalMarker(NULL_CONTEXT)) {
            marker.markUnallocated(id2);
        }

        assertThat(vectorStores.estimateAvailableReservedSpace())
                .isEqualTo(fStore.estimateAvailableReservedSpace() + iStore.estimateAvailableReservedSpace())
                .isGreaterThan(0);
    }

    @Test
    void creatingVectorShouldCreateStore() throws Exception {
        assertThat(fs.fileExists(vectorStoresStoreFile)).isTrue();
        assertThat(fs.fileExists(float64x4096File)).isFalse();
        assertThat(fs.fileExists(float64x4096IdFile)).isFalse();
        assertThat(fs.fileExists(float32x1024File)).isFalse();
        assertThat(fs.fileExists(float32x1024IdFile)).isFalse();
        assertThat(fs.fileExists(int64x32File)).isFalse();
        assertThat(fs.fileExists(int64x32IdFile)).isFalse();
        assertThat(fs.fileExists(int8x256File)).isFalse();
        assertThat(fs.fileExists(int8x256IdFile)).isFalse();

        final MutableLong sourceNodeId = new MutableLong(BlockConstants.NULL);
        final MutableLong targetNodeId = new MutableLong(BlockConstants.NULL);
        final MutableLong relationshipId = new MutableLong(BlockConstants.NULL);

        final StorageProperty sourceNodeVector =
                new PropertyKeyValue(42, random.randomValues().nextFloat64Vector(4096, 4096));
        final StorageProperty targetNodeVector =
                new PropertyKeyValue(23, random.randomValues().nextFloat32Vector(1024, 1024));
        final StorageProperty relationshipVector =
                new PropertyKeyValue(123, random.randomValues().nextInt8Vector(256, 256));

        createAndApplyTransaction((target, context, storeCursors) -> {
            sourceNodeId.setValue(createNode(target, context, IntSets.immutable.empty(), Set.of(sourceNodeVector)));

            targetNodeId.setValue(createNode(target, context, IntSets.immutable.empty(), Set.of(targetNodeVector)));

            relationshipId.setValue(createRelationship(
                            target,
                            context,
                            sourceNodeId.longValue(),
                            0,
                            targetNodeId.longValue(),
                            Set.of(relationshipVector))
                    .id());
        });

        assertThat(fs.fileExists(float64x4096File)).isTrue();
        assertThat(fs.fileExists(float64x4096IdFile)).isTrue();
        assertThat(fs.fileExists(vectorStoresStoreFile)).isTrue();
        assertThat(fs.fileExists(float32x1024File)).isTrue();
        assertThat(fs.fileExists(float32x1024IdFile)).isTrue();
        assertThat(fs.fileExists(int64x32File)).isFalse();
        assertThat(fs.fileExists(int64x32IdFile)).isFalse();
        assertThat(fs.fileExists(int8x256File)).isTrue();
        assertThat(fs.fileExists(int8x256IdFile)).isTrue();

        try (final StorageReader storageReader = storageEngine.newReader();
                final StoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                final StorageNodeCursor nodeCursor =
                        storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                final StorageRelationshipScanCursor relationshipCursor =
                        storageReader.allocateRelationshipScanCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                final StoragePropertyCursor propertyCursor =
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            nodeCursor.single(sourceNodeId.longValue());
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor)).containsExactly(sourceNodeVector);

            nodeCursor.single(targetNodeId.longValue());
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor)).containsExactly(targetNodeVector);

            relationshipCursor.single(relationshipId.longValue());
            assertThat(relationshipCursor.next()).isTrue();
            relationshipCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor)).containsExactly(relationshipVector);
        }
    }

    @Test
    void mutatingVectorShouldBeVisible() throws Exception {
        assertThat(fs.fileExists(vectorStoresStoreFile)).isTrue();
        assertThat(fs.fileExists(float64x4096File)).isFalse();
        assertThat(fs.fileExists(float64x4096IdFile)).isFalse();
        assertThat(fs.fileExists(float32x1024File)).isFalse();
        assertThat(fs.fileExists(float32x1024IdFile)).isFalse();
        assertThat(fs.fileExists(int64x32File)).isFalse();
        assertThat(fs.fileExists(int64x32IdFile)).isFalse();
        assertThat(fs.fileExists(int8x256File)).isFalse();
        assertThat(fs.fileExists(int8x256IdFile)).isFalse();

        final MutableLong sourceNodeId = new MutableLong(BlockConstants.NULL);
        final MutableLong targetNodeId = new MutableLong(BlockConstants.NULL);
        final MutableObject<RelationshipData> relationship = new MutableObject<>();

        final StorageProperty originalTargetNodeVector =
                new PropertyKeyValue(23, random.randomValues().nextFloat32Vector(1024, 1024));
        final StorageProperty relationshipVector =
                new PropertyKeyValue(123, random.randomValues().nextInt8Vector(256, 256));

        createAndApplyTransaction((target, context, storeCursors) -> {
            sourceNodeId.setValue(createNode(target, context, IntSets.immutable.empty(), Set.of()));

            targetNodeId.setValue(
                    createNode(target, context, IntSets.immutable.empty(), Set.of(originalTargetNodeVector)));

            relationship.setValue(createRelationship(
                    target,
                    context,
                    sourceNodeId.longValue(),
                    0,
                    targetNodeId.longValue(),
                    Set.of(relationshipVector)));
        });

        final StorageProperty createdSourceNodeVector =
                new PropertyKeyValue(42, random.randomValues().nextFloat64Vector(4096, 4096));

        final StorageProperty updatedTargetNodeVector;
        {
            StorageProperty updatedProp;
            do {
                updatedProp = new PropertyKeyValue(23, random.randomValues().nextFloat32Vector(1024, 1024));
            } while (updatedProp.equals(originalTargetNodeVector));
            updatedTargetNodeVector = updatedProp;
        }

        createAndApplyTransaction((target, context, storeCursors) -> {
            target.visitNodePropertyChanges(
                    sourceNodeId.longValue(), Set.of(createdSourceNodeVector), IntSets.immutable.empty());

            target.visitNodePropertyChanges(
                    targetNodeId.longValue(), Set.of(updatedTargetNodeVector), IntSets.immutable.empty());

            updateRelationship(
                    target,
                    relationship.getValue(),
                    Set.of(),
                    IntSets.immutable.of(relationshipVector.propertyKeyId()));
        });

        assertThat(fs.fileExists(float64x4096File)).isTrue();
        assertThat(fs.fileExists(float64x4096IdFile)).isTrue();
        assertThat(fs.fileExists(vectorStoresStoreFile)).isTrue();
        assertThat(fs.fileExists(float32x1024File)).isTrue();
        assertThat(fs.fileExists(float32x1024IdFile)).isTrue();
        assertThat(fs.fileExists(int64x32File)).isFalse();
        assertThat(fs.fileExists(int64x32IdFile)).isFalse();
        assertThat(fs.fileExists(int8x256File)).isTrue();
        assertThat(fs.fileExists(int8x256IdFile)).isTrue();

        try (final StorageReader storageReader = storageEngine.newReader();
                final StoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                final StorageNodeCursor nodeCursor =
                        storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                final StorageRelationshipScanCursor relationshipCursor =
                        storageReader.allocateRelationshipScanCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                final StoragePropertyCursor propertyCursor =
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            nodeCursor.single(sourceNodeId.longValue());
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor)).isNotEmpty().containsExactly(createdSourceNodeVector);

            nodeCursor.single(targetNodeId.longValue());
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor))
                    .doesNotContain(originalTargetNodeVector)
                    .containsExactly(updatedTargetNodeVector);

            relationshipCursor.single(relationship.getValue().id());
            assertThat(relationshipCursor.next()).isTrue();
            relationshipCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor))
                    .doesNotContain(relationshipVector)
                    .isEmpty();
        }
    }

    private Path storeFile(Vector.CoordinateType coordinateType, int dimensions) {
        final var storeFile = new VectorFile(coordinateType, dimensions);
        return stores.databaseLayout.file(storeFile).baseSegment();
    }

    private Path idFile(Vector.CoordinateType coordinateType, int dimensions) {
        final var storeFile = new VectorFile(coordinateType, dimensions);
        //noinspection OptionalGetWithoutIsPresent
        return stores.databaseLayout.idFile(storeFile).get().baseSegment();
    }
}
