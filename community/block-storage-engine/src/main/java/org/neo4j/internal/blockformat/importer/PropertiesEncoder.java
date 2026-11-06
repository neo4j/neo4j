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
import java.util.List;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.values.storable.Value;

interface PropertiesEncoder {
    void clear();

    void setEncodedProperties(EncodedProperties encodedProperties);

    default void setProperty(int propertyKeyId, Value value) {
        setProperty(new PropertyKeyValue(propertyKeyId, value));
    }

    void setProperty(StorageProperty property);

    default void setProperties(List<StorageProperty> properties) {
        properties.forEach(this::setProperty);
    }

    EncodedProperties encodeProperties(long startNodeId, long relationshipId) throws IOException;

    record EncodedProperties(BlockByteBuffer buffer, boolean offloaded) {
        /**
         * @return the size of the encoded properties
         */
        public int size() {
            return buffer.raw().remaining();
        }

        /**
         * @return the encoded properties as a byte array, using the position/limit of the {@link #buffer}
         */
        public byte[] asBytes() {
            return asBytes(buffer.raw());
        }

        /**
         * @return the buffer as a byte array, using the position/limit of the provided buffer
         */
        public static byte[] asBytes(ByteBuffer buffer) {
            try {
                buffer.mark();
                var data = new byte[buffer.remaining()];
                buffer.get(data);
                return data;
            } finally {
                buffer.reset();
            }
        }
    }
}
