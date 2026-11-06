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
package org.neo4j.internal.blockformat.dense;

import static org.neo4j.internal.blockformat.BlockLimitations.MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE;

import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;

public class DenseValue {
    BlockFormatVersion version; // Version is only serialized if there is data
    boolean propertiesOffloaded;

    BlockByteBuffer data;

    void ensureCapacity(int capacity) {
        int requestedCapacity = Integer.min(capacity, MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE);
        if (data == null || data.capacity() < requestedCapacity) {
            data = BlockByteBuffer.wrap(new byte[requestedCapacity]).limit(0);
        }
    }

    void initialize(BlockFormatVersion version, BlockByteBuffer data, boolean propertiesOffloaded) {
        this.version = version;
        this.data = data;
        this.propertiesOffloaded = propertiesOffloaded;
    }

    @Override
    public String toString() {
        return "DenseValue{" + "version=" + version + ", propertiesOffloaded=" + propertiesOffloaded + ", dataSize="
                + data.limit() + "}";
    }
}
