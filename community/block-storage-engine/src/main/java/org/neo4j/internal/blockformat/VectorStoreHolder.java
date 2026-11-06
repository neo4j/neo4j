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
import java.util.function.Consumer;
import org.neo4j.function.ThrowingConsumer;
import org.neo4j.graphdb.Resource;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.kernel.lifecycle.Lifecycle;
import org.neo4j.storageengine.CheckpointableStore;
import org.neo4j.storageengine.api.StorageFileSelection;

/// Holds references to vector stores and allows to get or create vector stores.
public interface VectorStoreHolder
        extends VectorStoreHolderMutator,
                VectorValueReaders,
                VectorValueWriters,
                Resource,
                Lifecycle,
                CheckpointableStore {

    /// Get the vector store for the given coordinate type and dimension.
    /// Create it, if it does not exist.
    /// Creating the vector store will be offloaded to [org.neo4j.storageengine.VectorStoreCreator]
    VectorStore getOrCreateNew(Vector.CoordinateType coordinateType, int dimensions);

    /// @see #getOrCreateNew(Vector.CoordinateType, int)
    default VectorStore getOrCreateNew(VectorStoreIdType idType) {
        return getOrCreateNew(idType.coordinate(), idType.dimensions());
    }

    /// Get the vector store for the given coordinate type and dimension, or `null` if the store does not exist.
    VectorStore maybeGet(Vector.CoordinateType coordinateType, int dimensions);

    VectorStore get(Vector.CoordinateType coordinateType, int dimensions);

    void idGenerators(Consumer<IdGenerator> visitor);

    <E extends Throwable> void visitAllStores(ThrowingConsumer<VectorStore, E> visitor) throws E;

    long estimateAvailableReservedSpace();

    boolean containsVectorData();

    Collection<Path> listFiles(StorageFileSelection selection);

    boolean enabled();

    /// Return the number of vector stores.
    /// Note that this number is not guaranteed to be transactionally up to date.
    /// It should only be used for statistical purposes.
    long numVectorStores();
}
