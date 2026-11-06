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
package org.neo4j.internal.blockformat.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.neo4j.index.internal.gbptree.MultiRootGBPTree.NO_MONITOR;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;

import java.util.UUID;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.index.internal.gbptree.CompactionReport;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.internal.blockformat.BlockStoreVersion;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.storageengine.StoreIds;
import org.neo4j.storageengine.api.StoreVersionIdentifier;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
class GBPTreeMetaDataStoreTest {
    @Inject
    private TestDirectory testDirectory;

    @Inject
    private FileSystemAbstraction fileSystem;

    @Inject
    private PageCache pageCache;

    private GBPTreeMetaDataStore metaDataStore;

    @AfterEach
    void tearDown() throws Exception {
        stopStore();
    }

    @Test
    void shouldBeAbleToPersistValuesOnRestart() throws Exception {
        // given
        startStore(ignored -> {}, NO_MONITOR);
        UUID databaseId = UUID.randomUUID();
        metaDataStore.setDatabaseIdUuid(databaseId, NULL_CONTEXT);
        var storeId = metaDataStore.getStoreId();

        // then
        assertThat(metaDataStore.getDatabaseIdUuid(NULL_CONTEXT)).contains(databaseId);

        // when
        restartStore();

        // then
        assertThat(metaDataStore.getDatabaseIdUuid(NULL_CONTEXT)).contains(databaseId);
        assertThat(metaDataStore.getStoreId()).isEqualTo(storeId);
    }

    @Test
    void shouldAllowInitializationHookOnCreationOnly() throws Exception {
        // given a non-existent store
        var initializationCalled = new MutableBoolean();
        byte customKey = 99;
        byte[] customValue = new byte[] {1, 2, 3, 5, 8};

        // when
        startStore(
                createdStore -> {
                    initializationCalled.setTrue();
                    createdStore.writeCustomField(customKey, customValue);
                },
                NO_MONITOR);

        // then
        assertThat(initializationCalled.booleanValue()).isTrue();
        assertThat(metaDataStore.getCustomField(customKey)).contains(customValue);

        // and when restarting
        stopStore();
        var initializationCalledOnRestart = new MutableBoolean();
        startStore(openedStore -> initializationCalledOnRestart.setTrue(), NO_MONITOR);

        // then
        assertThat(initializationCalledOnRestart.booleanValue()).isFalse();
        assertThat(metaDataStore.getCustomField(customKey)).contains(customValue);
    }

    @Test
    void shouldWriteAndReadX1RecordUnitSizes() throws Exception {
        // given
        startStore(ignored -> {}, NO_MONITOR);
        assertThat(metaDataStore.getX1NodeRecordUnitSize()).isNotPresent();
        assertThat(metaDataStore.getX1RelationshipRecordUnitSize()).isNotPresent();

        // when
        metaDataStore.setX1NodeRecordUnitSize(12);
        metaDataStore.setX1RelationshipRecordUnitSize(13);

        // then
        assertThat(metaDataStore.getX1NodeRecordUnitSize()).hasValue(12);
        assertThat(metaDataStore.getX1RelationshipRecordUnitSize()).hasValue(13);

        // and when
        metaDataStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        restartStore();

        // then
        assertThat(metaDataStore.getX1NodeRecordUnitSize()).hasValue(12);
        assertThat(metaDataStore.getX1RelationshipRecordUnitSize()).hasValue(13);
    }

    @Test
    void shouldWriteAndReadXdRecordUnitSizes() throws Exception {
        startStore(ignored -> {}, NO_MONITOR);
        assertThat(metaDataStore.getXdNodeRecordUnitSize()).isNotPresent();
        assertThat(metaDataStore.getXdRelationshipRecordUnitSize()).isNotPresent();

        metaDataStore.setXdNodeRecordUnitSize(112);
        metaDataStore.setXdRelationshipRecordUnitSize(112);

        assertThat(metaDataStore.getXdNodeRecordUnitSize()).hasValue(112);
        assertThat(metaDataStore.getXdRelationshipRecordUnitSize()).hasValue(112);

        metaDataStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        restartStore();

        assertThat(metaDataStore.getXdNodeRecordUnitSize()).hasValue(112);
        assertThat(metaDataStore.getXdRelationshipRecordUnitSize()).hasValue(112);
    }

    @Test
    void shouldCloseTheBackingTreeOnConstructorError() throws Exception {
        // when
        assertThatThrownBy(() -> startStore(
                        ignored -> {
                            throw new IllegalStateException("Testing safety here");
                        },
                        NO_MONITOR))
                .isInstanceOf(IllegalStateException.class);

        // then
        assertThat(pageCache.listExistingMappings()).isEmpty();
    }

    @Test
    void shouldOnlyCheckpointOnceDuringInitialization() {
        var checkpointCounter = new MutableInt();
        var monitor = new MultiRootGBPTree.Monitor.Adaptor() {
            @Override
            public void checkpointCompleted(CompactionReport compactionReport) {
                checkpointCounter.increment();
            }
        };
        startStore(
                store -> {
                    // when
                    assertThat(checkpointCounter.intValue()).isEqualTo(0);
                    store.writeCustomField((byte) 99, new byte[] {1, 2, 3});

                    // then
                    assertThat(checkpointCounter.intValue()).isEqualTo(0);
                },
                monitor);

        // and also
        assertThat(checkpointCounter.intValue()).isEqualTo(1);
    }

    @Test
    void shouldSkipCheckpointIfNoChanges() {
        // given
        startStore(ignored -> {}, NO_MONITOR);

        // when
        var flushEventProvider = mock(FileFlushEvent.FileFlushEventProvider.class);
        var flushEvent = mock(FileFlushEvent.class);
        when(flushEventProvider.beginFileFlush()).thenReturn(flushEvent);
        metaDataStore.checkpoint(flushEventProvider, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);

        // then
        verify(flushEvent).close();
        verifyNoMoreInteractions(flushEvent);
    }

    private void startStore(GBPTreeMetaDataStore.OnCreationHook onCreationHook, MultiRootGBPTree.Monitor treeMonitor) {
        if (metaDataStore == null) {
            metaDataStore = new GBPTreeMetaDataStore(
                    "my db",
                    pageCache,
                    fileSystem,
                    new StoreFile(testDirectory.file("metadatastore")),
                    false,
                    NULL_CONTEXT_FACTORY,
                    PageCacheTracer.NULL,
                    Sets.immutable.empty(),
                    false,
                    EmptyDependencyResolver.EMPTY_RESOLVER,
                    () -> {
                        StoreVersionIdentifier latestVersion =
                                BlockStoreVersions.INSTANCE.findLatestVersion(BlockStoreVersion.DEFAULT_NAME);
                        return StoreIds.generateNewStoreId(
                                latestVersion.getStorageEngineName(),
                                latestVersion.getFormatName(),
                                latestVersion.getMajorVersion(),
                                latestVersion.getMinorVersion(),
                                DatabaseCreationOptions.EMPTY_CREATION_OPTIONS);
                    },
                    onCreationHook,
                    treeMonitor);
        }
    }

    private void stopStore() throws Exception {
        if (metaDataStore != null) {
            metaDataStore.close();
            metaDataStore = null;
        }
    }

    private void restartStore() throws Exception {
        stopStore();
        startStore(ignored -> {}, NO_MONITOR);
    }
}
