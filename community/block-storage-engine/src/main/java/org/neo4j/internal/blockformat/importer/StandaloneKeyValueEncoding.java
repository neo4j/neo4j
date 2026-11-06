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

import static org.neo4j.internal.blockformat.PropertyValueFormat.FORMAT_FLAG_STANDALONE;
import static org.neo4j.internal.blockformat.VByte.decodeIntValue;
import static org.neo4j.internal.blockformat.VByte.encodeIntValue;
import static org.neo4j.internal.blockformat.VByte.intValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.sizeOfIntSizeIndex;
import static org.neo4j.io.ByteUnit.kibiBytes;

import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.neo4j.batchimport.api.input.InputEntityVisitor;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BufferFullException;
import org.neo4j.internal.blockformat.GraphUpdates;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.helpers.ArrayUtil;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

public class StandaloneKeyValueEncoding {
    private static final int HEADER_MARK_IDENTIFIER = 0b0100;
    private static final int HEADER_MARK_HAS_KEY_ID = 0b1000;
    private static final int HEADER_KEY_ID_MASK = 0b1111;
    private final ValueEncoder valueEncoder;
    private ByteBuffer tempEncodingBuffer = ByteBuffer.allocate((int) kibiBytes(500));

    public StandaloneKeyValueEncoding(GraphUpdates.VersionCustomizations versionCustomizations) {
        this.valueEncoder = new ValueEncoder((int) kibiBytes(100), versionCustomizations);
    }

    public ByteBuffer encodeProperties(Iterable<EntitiesToImportLater.InputProperty> rawProperties) {
        tempEncodingBuffer.clear();
        for (var rawProperty : rawProperties) {
            var valueBuffer = valueEncoder.write(rawProperty.value());
            int keyId = rawProperty.propertyKeyId();
            byte keyIdSizeCode = intValueSizeCode(keyId);
            byte valueSizeSizeCode = intValueSizeCode(valueBuffer.remaining());
            int spaceNeeded = 1 + sizeOfIntSizeIndex(valueSizeSizeCode) + valueBuffer.remaining();
            boolean keyIdIsInlined = keyId <= HEADER_KEY_ID_MASK;

            // header: [KKKK,kivv]
            //   k: 0=K K is key size code, 1=K is key ID
            //   i: property is "identifier" property
            //   v: value size code'
            byte header = (byte) (valueSizeSizeCode | (rawProperty.identifier() ? HEADER_MARK_IDENTIFIER : 0));
            if (keyIdIsInlined) {
                header |= HEADER_MARK_HAS_KEY_ID;
                header |= (byte) (keyId << 4);
            } else {
                header |= (byte) (keyIdSizeCode << 4);
                spaceNeeded += sizeOfIntSizeIndex(keyIdSizeCode);
            }

            if (spaceNeeded > tempEncodingBuffer.remaining()) {
                tempEncodingBuffer = grow(tempEncodingBuffer, spaceNeeded);
            }

            tempEncodingBuffer.put(header);
            if (!keyIdIsInlined) {
                encodeIntValue(keyId, keyIdSizeCode, tempEncodingBuffer);
            }
            encodeIntValue(valueBuffer.remaining(), valueSizeSizeCode, tempEncodingBuffer);
            tempEncodingBuffer.put(valueBuffer);
        }
        return tempEncodingBuffer.flip();
    }

    public ByteBuffer encodeSingleValue(Value value) {
        return valueEncoder.write(value);
    }

    static void decodeRawProperties(ByteBuffer properties, InputEntityVisitor visitor) {
        MutableIntList removedProperties = null;
        while (properties.remaining() > 0) {
            byte header = properties.get();
            int propertyKeyId;
            if ((header & HEADER_MARK_HAS_KEY_ID) != 0) {
                propertyKeyId = (header >> 4) & HEADER_KEY_ID_MASK;
            } else {
                propertyKeyId = decodeIntValue((byte) ((header >> 4) & 0x3), properties);
            }
            int valueSize = decodeIntValue((byte) (header & 0x3), properties);
            boolean identifier = (header & HEADER_MARK_IDENTIFIER) != 0;
            int position = properties.position();
            Value value = decodeValue(properties);
            if (value == Values.NO_VALUE) {
                if (removedProperties == null) {
                    removedProperties = IntLists.mutable.empty();
                }
                removedProperties.add(propertyKeyId);
            } else {
                visitor.property(propertyKeyId, value, identifier);
            }
            properties.position(position + valueSize);
        }
        if (removedProperties != null) {
            visitor.removedProperties(removedProperties.toArray());
        }
    }

    protected static Value decodeValue(ByteBuffer buffer) {
        return PropertyValueFormat.readStandalone(BlockByteBuffer.wrap(buffer.duplicate()));
    }

    private ByteBuffer grow(ByteBuffer buffer, int spaceNeeded) {
        int newSize = Math.max(buffer.capacity() * 2, buffer.capacity() + spaceNeeded);
        var largerBuffer = ByteBuffer.allocate(newSize);
        largerBuffer.put(buffer.flip());
        return largerBuffer;
    }

    static class ValueEncoder {
        private final PropertyValueFormat writer;
        private BlockByteBuffer buf;

        ValueEncoder(int chunkSize, GraphUpdates.VersionCustomizations versionCustomizations) {
            this.buf = BlockByteBuffer.allocate(chunkSize);
            this.writer = new PropertyValueFormat(-1, null, versionCustomizations, FORMAT_FLAG_STANDALONE);
        }

        public ByteBuffer write(Value value) {
            try {
                buf.clear();
                writer.prepare(buf);
                value.writeTo(writer);
                buf.flip();
                return buf.raw();
            } catch (BufferOverflowException | BufferFullException e) {
                final int newSize = newSizeGrow(value);
                buf = BlockByteBuffer.allocate(newSize);
                return write(value);
            }
        }

        private int newSizeGrow(Value value) {
            long old = buf.capacity();
            if (old == ArrayUtil.MAX_ARRAY_SIZE) {
                throw new RuntimeException("Unable to allocate array bigger than " + ArrayUtil.MAX_ARRAY_SIZE);
            }
            long newSize = Math.max(old * 2, writer.worstCaseSize(value));
            return Math.toIntExact(Math.min(newSize, ArrayUtil.MAX_ARRAY_SIZE));
        }
    }
}
