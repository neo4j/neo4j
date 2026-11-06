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
package org.neo4j.internal.blockformat.importer;

import java.io.IOException;
import java.nio.ByteBuffer;
import org.neo4j.internal.blockformat.importer.ByteBuffersObjectPool.BorrowFromPoolException;

/**
 * Central point of access to {@link ByteBuffer}s of various types/sizes
 */
interface ByteBufferPool extends AutoCloseable {

    enum BufferType {
        /**
         * {@link ByteBuffer} for holding simple relationship records minus any properties
         */
        RECORDS,
        /**
         * {@link ByteBuffer} for holding relationship IDs for later sorting
         */
        INDEX,
        /**
         * {@link ByteBuffer} for holding pointers to relationship records/properties, especially for dense nodes
         */
        POINTERS,
        /**
         * {@link ByteBuffer} for holding property data of relationships
         */
        PROPERTIES
    }

    /**
     * @param type the type of {@link ByteBuffer} to acquire
     * @return the buffer of the requested type/size
     * @throws BorrowFromPoolException if unable to get a buffer from the underlying pool
     */
    ByteBuffer acquire(BufferType type) throws BorrowFromPoolException;

    /**
     * @param type the type of {@link ByteBuffer} to release
     * @param buffer the buffer to release
     */
    void release(BufferType type, ByteBuffer buffer);

    @Override
    void close() throws IOException;
}
