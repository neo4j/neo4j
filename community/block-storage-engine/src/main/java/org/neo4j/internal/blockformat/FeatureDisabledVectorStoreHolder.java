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

import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.function.Consumer;
import org.neo4j.function.ThrowingConsumer;
import org.neo4j.graphdb.Vector;
import org.neo4j.graphdb.Vector.CoordinateType;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.storageengine.api.StorageFileSelection;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.util.Preconditions;

class FeatureDisabledVectorStoreHolder extends LifecycleAdapter implements VectorStoreHolder {
    static final VectorStoreHolder INSTANCE = new FeatureDisabledVectorStoreHolder();

    private FeatureDisabledVectorStoreHolder() {}

    @Override
    public boolean enabled() {
        return false;
    }

    @Override
    public void close() {}

    @Override
    public VectorStore getOrCreateNew(Vector.CoordinateType coordinateType, int dimensions) {
        throw new UnsupportedOperationException(
                "Cannot create %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }

    @Override
    public VectorStore maybeGet(CoordinateType coordinateType, int dimensions) {
        throw new UnsupportedOperationException(
                "Cannot access %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }

    @Override
    public VectorStore get(CoordinateType coordinateType, int dimensions) {
        throw new UnsupportedOperationException(
                "Cannot access %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }

    @Override
    public void ensureAllowedToCreateStore(Vector.CoordinateType coordinateType, int dimensions) {
        throw new UnsupportedOperationException(
                "Cannot create %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }

    @Override
    public void createAndAddVectorStore(Vector.CoordinateType coordinateType, int dimensions) {
        throw new UnsupportedOperationException(
                "Cannot create %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }

    @Override
    public void removeVectorStore(
            Vector.CoordinateType coordinateType, int dimensions, TransactionApplicationMode mode) {
        Preconditions.checkState(mode.isReverseStep(), "Should only be called in reverse transaction application.");
    }

    @Override
    public VectorValueReader maybeReaderFor(Vector.CoordinateType coordinateType, int dimensions) {
        throw new UnsupportedOperationException(
                "Cannot read from %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }

    @Override
    public VectorValueReader readerFor(final CoordinateType coordinateType, final int dimensions) {
        throw new UnsupportedOperationException(
                "Cannot read from %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }

    @Override
    public VectorValueWriter writerFor(Vector.CoordinateType coordinateType, int dimensions) {
        throw new UnsupportedOperationException(
                "Cannot write to %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }

    @Override
    public void checkpoint(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext) {}

    @Override
    public StoreFile storeFile() {
        throw new UnsupportedOperationException(
                "Cannot provide a path for %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }

    @Override
    public void idGenerators(Consumer<IdGenerator> visitor) {}

    @Override
    public <E extends Throwable> void visitAllStores(ThrowingConsumer<VectorStore, E> visitor) {}

    @Override
    public long estimateAvailableReservedSpace() {
        return 0;
    }

    @Override
    public boolean containsVectorData() {
        return false;
    }

    @Override
    public Collection<Path> listFiles(StorageFileSelection selection) {
        return List.of();
    }

    @Override
    public long numVectorStores() {
        // This might be incorrect during recovery. That's OK.
        return 0;
    }
}
