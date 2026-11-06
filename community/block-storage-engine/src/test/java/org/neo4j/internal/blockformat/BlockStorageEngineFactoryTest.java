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
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.layout.block.BlockDatabaseExistMarker;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProviders;
import org.neo4j.kernel.recovery.Recovery.StoreFileChecker;
import org.neo4j.storageengine.api.StorageFilesState;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@SuppressWarnings("OptionalGetWithoutIsPresent")
@EphemeralPageCacheExtension
class BlockStorageEngineFactoryTest {
    @Inject
    protected FileSystemAbstraction fs;

    @Inject
    protected PageCache pageCache;

    @Inject
    private TestDirectory directory;

    protected BlockDatabaseLayout layout;

    @BeforeEach
    void setUp() throws IOException {
        layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        // Make sure all files exist by starting and immediately stopping a storage engine.
        var builder = new BlockStorageEngineForTest.Builder(fs, layout, pageCache);
        var storageEngine = customizeStorageEngineBuilder(builder).build();
        storageEngine.start();
        customizeStorageEngine(storageEngine);
        storageEngine.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, CursorContext.NULL_CONTEXT);
        storageEngine.shutdown();
    }

    protected BlockStorageEngineForTest.Builder customizeStorageEngineBuilder(
            BlockStorageEngineForTest.Builder builder) {
        return builder;
    }

    protected void customizeStorageEngine(BlockStorageEngine storageEngine) {}

    protected StoreFileChecker storeFileChecker(KernelVersion kernelVersion) {
        return isDirty -> new BlockStorageEngineFactory()
                .checkStoreFileState(fs, layout, pageCache, KernelVersionProviders.fixed(kernelVersion), isDirty);
    }

    @Test
    void checkStoreFileStateShouldBeRecoveredIfAllFilesExist() {

        final var storeFileChecker = storeFileChecker(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(storeFileChecker.check(false)).isEqualTo(StorageFilesState.recoveredState());
        assertThat(storeFileChecker.check(true)).isEqualTo(StorageFilesState.recoveredState());
    }

    @Test
    void checkStoreFileStateShouldBeRecoverableIfIdFileIsMissing() throws IOException {
        layout.idFile(BlockDatabaseFile.SHARED_X1_STORE).get().delete(fs);

        final var storeFileChecker = storeFileChecker(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(storeFileChecker.check(false)).isEqualTo(StorageFilesState.recoverableState());
        assertThat(storeFileChecker.check(true)).isEqualTo(StorageFilesState.recoverableState());
    }

    @Test
    void checkStoreFileStateShouldBeUnrecoverableIfStoreFileIsMissing() throws IOException {
        layout.sharedX1Store().delete(fs);

        final var storeFileChecker = storeFileChecker(LatestVersions.LATEST_KERNEL_VERSION);
        assertThat(storeFileChecker.check(false))
                .isEqualTo(StorageFilesState.unrecoverableState(List.of(layout.sharedX1Store())));

        // should not be in a position to reach this state, but it should be consistent
        assertThat(storeFileChecker.check(true))
                .isEqualTo(StorageFilesState.unrecoverableState(List.of(layout.sharedX1Store())));
    }

    @Test
    void listStorageFilesContainsUniqueEntries() throws IOException {
        BlockStorageEngineFactory engineFactory = new BlockStorageEngineFactory();
        var files = engineFactory.listStorageFiles(fs, layout);
        assertThat(files).isEqualTo(files.stream().distinct().toList());
    }

    @Test
    void listStorageFilesContainsExistsMarker() throws IOException {
        BlockStorageEngineFactory engineFactory = new BlockStorageEngineFactory();
        var files = engineFactory.listStorageFiles(fs, layout);

        Function<Path, String> stringify =
                (pth) -> layout.databaseDirectory().relativize(pth).toString();
        assertThat(files.stream().map(stringify)).contains(BlockDatabaseFile.EXISTS_MARKER.getName());
    }

    @Test
    void ensureCommunityBlockExistsMarkerIsMappedCorrectly() {
        assertThat(BlockDatabaseFile.EXISTS_MARKER.getName()).isEqualTo(BlockDatabaseExistMarker.INSTANCE.getName());
        assertThat(BlockDatabaseFile.EXISTS_MARKER.hasIdFile())
                .isEqualTo(BlockDatabaseExistMarker.INSTANCE.hasIdFile());
    }
}
