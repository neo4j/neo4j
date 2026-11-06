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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.values.storable.Values.NO_VALUE;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.huge.HugeEntityStore;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

class BlockPropertyCursorTest {
    private static final long OWNER_ID = 1;
    private static final int KEY = 0;

    private final Stores stores = mock(Stores.class);
    private BlockPropertyCursor cursor;

    @BeforeEach
    void setup() {
        cursor = new BlockPropertyCursor(
                stores, CursorAccessPatternTracer.NO_TRACING, NULL_CONTEXT, null, EmptyMemoryTracker.INSTANCE, null);
    }

    @Test
    void shouldReturnIncludedValue() {
        // when
        var numKeys = cursor.readPropertyValuesFrom(
                OWNER_ID, EntityType.NODE, PropertySelection.ALL_PROPERTIES, propertyBlock(Values.intValue(42)));

        // then
        assertThat(numKeys).isEqualTo(1);
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.propertyKey()).isEqualTo(KEY);
        assertThat(cursor.propertyValue()).isEqualTo(Values.intValue(42));
    }

    @Test
    void shouldReturnNoValueForIncludedValueThatDecodesAsNull() {
        // when
        cursor.readPropertyValuesFrom(
                OWNER_ID, EntityType.NODE, PropertySelection.ALL_PROPERTIES, propertyBlock(NO_VALUE));

        // then
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.propertyKey()).isEqualTo(KEY);
        assertThat(cursor.propertyValue()).isEqualTo(NO_VALUE);
    }

    @Test
    void shouldFailWhenRequestingValueExcludedBySelection() {
        // when
        cursor.readPropertyValuesFrom(
                OWNER_ID,
                EntityType.NODE,
                PropertySelection.onlyKeysSelection(KEY),
                propertyBlock(Values.intValue(42)));

        // then
        assertThat(cursor.next()).isTrue();
        assertThatThrownBy(cursor::propertyValue).isInstanceOf(AssertionError.class);
    }

    private static BlockByteBuffer propertyBlock(Value value) {
        var encodedValue = BlockByteBuffer.allocate(64);
        var format = new PropertyValueFormat(OWNER_ID, EntityType.NODE, SUPPORT_EVERYTHING);
        format.prepare(encodedValue);
        value.writeTo(format);
        encodedValue.flip();
        var block = BlockByteBuffer.allocate(64);
        MutableProperties.write(
                new HugeEntityStore.HugeProperties(
                        new int[] {KEY}, new Value[] {value}, new BlockByteBuffer[] {encodedValue}),
                block);
        return block.position(0);
    }
}
