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
import java.io.UncheckedIOException;
import java.util.function.Supplier;
import org.neo4j.graphdb.Vector;
import org.neo4j.storageengine.VectorStoreCreator;

public class DirectVectorStoreCreator implements VectorStoreCreator {
    /// This field is a Supplier because of a circular dependency:
    /// A [Stores.Builder] expects a [VectorStoreCreator] and
    /// a [VectorStoreCreator] expects a [VectorStoreHolder], which we can only get a hold
    /// of after [Stores.Builder] has built the stores.
    private final Supplier<VectorStoreHolderMutator> vectorStores;

    private DirectVectorStoreCreator(Supplier<VectorStoreHolderMutator> vectorStores) {
        this.vectorStores = vectorStores;
    }

    ///  Disallow already existing [VectorStoreHolderMutator]
    public static DirectVectorStoreCreator of(Supplier<VectorStoreHolderMutator> vectorStores) {
        return new DirectVectorStoreCreator(vectorStores);
    }

    @Override
    public void createVectorStore(Vector.CoordinateType coordinateType, int dimensions) {
        try {
            vectorStores.get().createAndAddVectorStore(coordinateType, dimensions);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
