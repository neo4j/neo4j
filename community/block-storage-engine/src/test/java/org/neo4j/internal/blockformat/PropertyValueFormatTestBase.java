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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;

import java.io.IOException;
import java.util.HashMap;
import org.apache.commons.lang3.mutable.MutableInt;
import org.junit.jupiter.api.BeforeEach;
import org.neo4j.graphdb.Vector;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.values.storable.ArrayValue;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.VectorArray;
import org.neo4j.values.storable.VectorValue;

abstract class PropertyValueFormatTestBase {
    protected static final int LIMIT_BIG_PROPERTY = 100; // Strings & arrays longer than this are considered "big"

    protected BlockByteBuffer readBuffer;
    protected BlockByteBuffer writeBuffer;
    protected BlockByteBuffer bigValueBuffer;
    protected BigPropertyValueStore bigValueStore;
    protected VectorStoreHolder vectorStores;
    protected PropertyValueFormat propertyValueFormat;
    protected TrackedReusableBlockByteBuffer reusedBuffer =
            new TrackedReusableBlockByteBuffer(EmptyMemoryTracker.INSTANCE);

    @SuppressWarnings("unused")
    protected BlockCachedStoreCursors storeCursors;

    @BeforeEach
    void setupPropertyValueFormat() {
        propertyValueFormat = instantiatePropertyValueFormat();
    }

    protected PropertyValueFormat instantiatePropertyValueFormat() {
        return new PropertyValueFormat(NULL, null, SUPPORT_EVERYTHING);
    }

    void setupForValue(Value v) {
        // Prepares buffer for tests using the worst case size of the value
        setupWithSize((int) propertyValueFormat.worstCaseSize(v));
    }

    void setupWithSize(int size) {
        final byte[] sizedData = new byte[size];
        writeBuffer = BlockByteBuffer.wrap(sizedData);
        readBuffer = BlockByteBuffer.wrap(sizedData);
        propertyValueFormat.prepare(writeBuffer);
    }

    protected Value readValue() {
        return readValue(false);
    }

    protected Value readValue(boolean eager) {
        var value = PropertyValueFormat.read(
                readBuffer,
                bigValueStore,
                vectorStores,
                storeCursors,
                new TrackedReusableBlockByteBuffer(EmptyMemoryTracker.INSTANCE));
        return eager ? PropertyValueFormat.ensureEagerlyRead(value, EmptyMemoryTracker.INSTANCE) : value;
    }

    protected void writeValue(Value value) throws IOException {
        writeValue(value, false);
    }

    protected void writeValue(Value value, boolean forceBig) throws IOException {
        final boolean isBig = forceBig
                || switch (value) {
                    case final TextValue textValue when textValue.length() > LIMIT_BIG_PROPERTY -> true;
                    case final ArrayValue arrayValue when arrayValue.intSize() > LIMIT_BIG_PROPERTY -> true;
                    default -> false;
                };

        if (isBig) {
            bigValueBuffer = BlockByteBuffer.allocate(writeBuffer.capacity());

            bigValueStore = mock(BigPropertyValueStore.class);
            when(bigValueStore.read(any(), anyLong(), any(), any(), anyLong())).thenReturn(bigValueBuffer);

            propertyValueFormat.prepare(bigValueBuffer);
        }

        value.writeTo(propertyValueFormat);

        if (isBig) {
            bigValueBuffer.flip();

            final PropertyValueFormat.WritePointerValue pointer = propertyValueFormat.createBigPropertyPointer(NULL);
            propertyValueFormat.prepare(writeBuffer);
            pointer.writeTo(propertyValueFormat);
        }
    }

    protected void writeVector(VectorValue vector) throws IOException {
        final BlockByteBuffer vectorBuffer = BlockByteBuffer.allocate((int) propertyValueFormat.worstCaseSize(vector));

        final VectorPropertyValueRecord record = mock(VectorPropertyValueRecord.class);
        final VectorValueReaders.VectorValueReader reader = mock(VectorValueReaders.VectorValueReader.class);
        vectorStores = mock(VectorStoreHolder.class);
        when(record.buffer()).thenReturn(vectorBuffer);
        when(reader.read(anyLong(), anyLong(), any(), any(), any())).thenReturn(record);
        when(vectorStores.readerFor(any(VectorStoreIdType.class))).thenReturn(reader);
        when(vectorStores.readerFor(any(Vector.CoordinateType.class), anyInt())).thenReturn(reader);

        propertyValueFormat.prepare(vectorBuffer);
        vector.writeTo(propertyValueFormat);
        vectorBuffer.flip();

        final PropertyValueFormat.WritePointerValue pointer =
                propertyValueFormat.createVectorPropertyPointer(NULL, vector.dimensions());
        setupForValue(pointer);
        pointer.writeTo(propertyValueFormat);
    }

    protected PropertyValueFormat.VectorPointerArrayWriteValue convertToVectorPointerArray(VectorArray vectorArray) {
        var ids = new VectorPropertyValueRecord.VectorRecordId[vectorArray.intSize()];
        var idAllocator = new HashMap<VectorStoreIdType, MutableInt>();
        for (int i = 0; i < ids.length; i++) {
            VectorValue vector = vectorArray.value(i);
            var type = new VectorStoreIdType(vector.coordinateType(), vector.dimensions());
            long id = idAllocator.computeIfAbsent(type, t -> new MutableInt()).getAndIncrement();
            ids[i] = new VectorPropertyValueRecord.VectorRecordId(type, id);
        }
        return new PropertyValueFormat.VectorPointerArrayWriteValue(ids);
    }
}
