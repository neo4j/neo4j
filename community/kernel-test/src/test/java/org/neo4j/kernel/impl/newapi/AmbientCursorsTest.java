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
package org.neo4j.kernel.impl.newapi;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.internal.schema.StorageEngineIndexingBehaviour;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.StorageRelationshipScanCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;

class AmbientCursorsTest {
    private final StorageReader storageReader = mock(StorageReader.class);
    private final StoreCursors storeCursors = mock(StoreCursors.class);
    private final StorageNodeCursor storeNodeCursor = mock(StorageNodeCursor.class);
    private final StoragePropertyCursor storePropertyCursor = mock(StoragePropertyCursor.class);
    private final StorageRelationshipScanCursor storeRelationshipScanCursor = mock(StorageRelationshipScanCursor.class);

    @BeforeEach
    void setUp() {
        when(storageReader.allocateNodeCursor(any(), any(), any())).thenReturn(storeNodeCursor);
        when(storageReader.allocatePropertyCursor(any(), any(), any())).thenReturn(storePropertyCursor);
        when(storageReader.allocateRelationshipScanCursor(any(), any(), any())).thenReturn(storeRelationshipScanCursor);
    }

    @Test
    void ambientCursorsAreNotAccountedByPooledCursors() {
        DefaultPooledCursors pooled = pooledCursors();
        AmbientCursors ambient = pooled.createAmbientCursors(INSTANCE);
        ambient.initialize(NULL_CONTEXT);
        allocateAll(ambient);

        ambient.close();

        assertThatCode(pooled::assertClosed).doesNotThrowAnyException();
        assertThatCode(pooled::release).doesNotThrowAnyException();
    }

    @Test
    void closingAmbientCursorsReleasesUnderlyingStoreCursors() {
        DefaultPooledCursors pooled = pooledCursors();
        AmbientCursors ambient = pooled.createAmbientCursors(INSTANCE);
        ambient.initialize(NULL_CONTEXT);
        allocateAll(ambient);

        ambient.close();

        // Each kind is allocated twice: once full-access ("local") and once access-mode restricted.
        verify(storeNodeCursor, times(2)).close();
        verify(storePropertyCursor, times(2)).close();
        verify(storeRelationshipScanCursor, times(2)).close();
    }

    @Test
    void closingAmbientCursorsClosesRemainingCursorsWhenOneCloseFails() {
        DefaultPooledCursors pooled = pooledCursors();
        AmbientCursors ambient = pooled.createAmbientCursors(INSTANCE);
        ambient.initialize(NULL_CONTEXT);
        allocateAll(ambient);
        doThrow(new RuntimeException("close failed")).when(storeNodeCursor).close();

        assertThatThrownBy(ambient::close).isInstanceOf(RuntimeException.class);

        // Each kind is allocated twice: once full-access ("local") and once access-mode restricted.
        verify(storeNodeCursor, times(2)).close();
        verify(storePropertyCursor, times(2)).close();
        verify(storeRelationshipScanCursor, times(2)).close();
    }

    @SuppressWarnings("resource")
    private static void allocateAll(AmbientCursors ambient) {
        ambient.localNodeCursor();
        ambient.localPropertyCursor();
        ambient.localRelationshipCursor();
        ambient.restrictedNodeCursor();
        ambient.restrictedPropertyCursor();
        ambient.restrictedRelationshipCursor();
    }

    private DefaultPooledCursors pooledCursors() {
        return new DefaultPooledCursors(
                storageReader,
                storeCursors,
                Config.newBuilder()
                        .set(GraphDatabaseInternalSettings.fail_on_leaked_cursors, true)
                        .set(GraphDatabaseInternalSettings.track_cursor_close, true)
                        .build(),
                mock(StorageEngineIndexingBehaviour.class),
                false);
    }
}
