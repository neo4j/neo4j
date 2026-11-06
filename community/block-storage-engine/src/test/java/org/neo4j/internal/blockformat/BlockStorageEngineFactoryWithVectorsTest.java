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
import java.util.List;
import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.Vector;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.StorageFilesState;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;

@EphemeralPageCacheExtension
class BlockStorageEngineFactoryWithVectorsTest extends BlockStorageEngineFactoryTest {
    private static final VectorStoreIdType INT8_22D = new VectorStoreIdType(Vector.CoordinateType.INTEGER8, 22);
    private static final VectorStoreIdType FLOAT32_33D = new VectorStoreIdType(Vector.CoordinateType.FLOAT32, 33);

    @Override
    protected void customizeStorageEngine(BlockStorageEngine storageEngine) {
        storageEngine.stores().vectorStores.getOrCreateNew(INT8_22D);
        storageEngine.stores().vectorStores.getOrCreateNew(FLOAT32_33D);
    }

    @Test
    void checkStoreFileStateShouldBeRecoveredIfVectorStoreFilesExist() {
        final var storeFileChecker = storeFileChecker(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED);
        assertThat(storeFileChecker.check(true)).isEqualTo(StorageFilesState.recoveredState());
        assertThat(storeFileChecker.check(false)).isEqualTo(StorageFilesState.recoveredState());
    }

    @Test
    void checkStoreFileStateShouldBeRecoverableIfVectorIdFileIsMissing() throws IOException {
        layout.idFile(layout.vectorFile(INT8_22D.coordinate(), INT8_22D.dimensions()))
                .orElseThrow()
                .delete(fs);

        final var storeFileChecker = storeFileChecker(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED);
        // we cannot trust tree in dirty state, thus cannot determine recoverability by that alone
        assertThat(storeFileChecker.check(true)).isEqualTo(StorageFilesState.recoveredState());
        assertThat(storeFileChecker.check(false)).isEqualTo(StorageFilesState.recoverableState());
    }

    @Test
    void checkStoreFileStateMayBeRecoverableIfVectorStoreFileIsMissing() throws IOException {
        layout.vectorStore(INT8_22D.coordinate(), INT8_22D.dimensions()).delete(fs);

        final var storeFileChecker = storeFileChecker(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED);
        // we cannot trust tree in dirty state, thus cannot determine recoverability by that alone
        assertThat(storeFileChecker.check(true)).isEqualTo(StorageFilesState.recoveredState());
        assertThat(storeFileChecker.check(false))
                .isEqualTo(StorageFilesState.unrecoverableState(
                        List.of(layout.vectorStore(INT8_22D.coordinate(), INT8_22D.dimensions()))));
    }

    @Test
    void checkStoreFileStateMayBeRecoverableIfVectorStoresStoreFileIsMissing() throws IOException {
        layout.vectorStoresStore().delete(fs);

        final var storeFileChecker = storeFileChecker(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED);
        // we cannot trust tree in dirty state, thus cannot determine recoverability by that alone
        assertThat(storeFileChecker.check(true)).isEqualTo(StorageFilesState.recoveredState());
        assertThat(storeFileChecker.check(false))
                .isEqualTo(StorageFilesState.unrecoverableState(List.of(layout.vectorStoresStore())));
    }

    @Test
    void checkStoreFileStateShouldBeRecoveredIfVectorStoresStoreFileIsMissingOnOlderKernelVersion() throws IOException {
        layout.vectorStoresStore().delete(fs);

        final var storeFileChecker =
                storeFileChecker(KernelVersion.precedingVersion(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
        assertThat(storeFileChecker.check(true)).isEqualTo(StorageFilesState.recoveredState());
        assertThat(storeFileChecker.check(false)).isEqualTo(StorageFilesState.recoveredState());
    }
}
