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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.internal.blockformat.PropertyValueFormat.FORMAT_FLAG_STANDALONE;

import org.eclipse.collections.api.block.function.primitive.ByteToByteFunction;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.VectorValue;

class PropertyValueFormatStandaloneModeTest extends PropertyValueFormatTest {
    @Override
    protected PropertyValueFormat instantiatePropertyValueFormat() {
        return new PropertyValueFormat(BlockConstants.NULL, null, SUPPORT_EVERYTHING, FORMAT_FLAG_STANDALONE);
    }

    @Override
    protected void writeValue(Value value) {
        value.writeTo(propertyValueFormat);
    }

    @Override
    protected void writeVector(VectorValue vector) {
        vector.writeTo(propertyValueFormat);
    }

    @Override
    protected Value readValue(boolean eager) {
        var value = PropertyValueFormat.readStandalone(readBuffer);
        return eager ? PropertyValueFormat.ensureEagerlyRead(value, EmptyMemoryTracker.INSTANCE) : value;
    }

    @Override
    protected void corruptBigValueHeader(int offset, ByteToByteFunction corruptor) {
        byte header = readBuffer.get(offset);
        readBuffer.put(offset, corruptor.valueOf(header));
    }

    // In standalone mode VectorArray is handled more directly w/o the need to first convert to vector pointer array
    @Override
    @ParameterizedTest
    @ValueSource(ints = {2, 20})
    void shouldReadAndWriteVectorArray(int arrayLength) {
        // given
        var vectorArray = random.randomValues().nextVectorArray(arrayLength, arrayLength);
        setupForValue(vectorArray);

        // when
        writeValue(vectorArray);

        // then
        var readValue = readValue(true);
        assertThat(readValue).isEqualTo(vectorArray);
    }
}
