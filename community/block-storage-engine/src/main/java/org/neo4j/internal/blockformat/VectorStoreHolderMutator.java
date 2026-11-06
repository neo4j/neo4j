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

import java.io.IOException;
import org.neo4j.graphdb.Vector;
import org.neo4j.storageengine.api.TransactionApplicationMode;

/// Creates and removes [VectorStore]s from some holder
public interface VectorStoreHolderMutator {

    /// Ensure that a store does not yet exist. This is to fail earlier on unexpected file system changes
    /// (e.g. a user manually creating a file), before we have written the commands to the TX log.
    void ensureAllowedToCreateStore(Vector.CoordinateType coordinateType, int dimensions);

    /// Create a vector store file for the given coordinate type and dimension.
    /// Implementations can cache the [VectorStore].
    /// Intended to only be called on transaction application.
    void createAndAddVectorStore(Vector.CoordinateType coordinateType, int dimensions) throws IOException;

    /// Removes a vector store for the given coordinate type and dimension.
    /// Should not removed the file, but will remove from any cache.
    /// Intended to only be used in backwards-recovery.
    void removeVectorStore(Vector.CoordinateType coordinateType, int dimensions, TransactionApplicationMode mode)
            throws IOException;
}
