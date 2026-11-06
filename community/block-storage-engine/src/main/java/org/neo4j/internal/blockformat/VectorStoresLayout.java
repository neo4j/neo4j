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

import static org.neo4j.values.storable.VectorValue.vectorCoordinateTypeCode;

import java.util.Objects;
import org.neo4j.graphdb.Vector;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.kernel.impl.index.schema.NullValue;
import org.neo4j.values.storable.VectorValue;

public class VectorStoresLayout extends Layout.Adapter<VectorStoresLayout.Key, NullValue> {
    public static final VectorStoresLayout VECTOR_STORES_LAYOUT = new VectorStoresLayout();

    protected static final class Key {
        Vector.CoordinateType coordinateType;
        int dimensions;

        public Key() {}

        public Key(Vector.CoordinateType coordinateType, int dimensions) {
            this.coordinateType = coordinateType;
            this.dimensions = dimensions;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) return false;
            Key key = (Key) o;
            return dimensions == key.dimensions && coordinateType == key.coordinateType;
        }

        @Override
        public int hashCode() {
            return Objects.hash(coordinateType, dimensions);
        }

        @Override
        public String toString() {
            return "Key[" + "coordinateType=" + coordinateType + ", " + "dimensions=" + dimensions + ']';
        }
    }

    private VectorStoresLayout() {
        super(false, Layout.namedIdentifier("vecs", 237497238), 1, 0);
    }

    @Override
    public NullValue newValue() {
        return NullValue.INSTANCE;
    }

    @Override
    public int valueSize(NullValue unused) {
        return NullValue.SIZE;
    }

    @Override
    public void writeValue(PageCursor cursor, NullValue unused) {
        // nothing to write
    }

    @Override
    public void readValue(PageCursor cursor, NullValue into, int valueSize) {
        // nothing to read
    }

    @Override
    public Key newKey() {
        return new Key();
    }

    @Override
    public Key copyKey(Key key, Key into) {
        into.coordinateType = key.coordinateType;
        into.dimensions = key.dimensions;
        return into;
    }

    @Override
    public int keySize(Key key) {
        return Byte.BYTES + Integer.BYTES;
    }

    @Override
    public void writeKey(PageCursor cursor, Key key) {
        cursor.putByte(vectorCoordinateTypeCode(key.coordinateType));
        cursor.putInt(key.dimensions);
    }

    @Override
    public void readKey(PageCursor cursor, Key into, int keySize) {
        into.coordinateType = vectorCoordinateType(cursor, cursor.getByte());
        into.dimensions = cursor.getInt();
    }

    @Override
    public void initializeAsLowest(Key key) {
        key.coordinateType = Vector.CoordinateType.INTEGER8;
        key.dimensions = VectorValue.MIN_VECTOR_DIMENSIONS - 1;
    }

    @Override
    public void initializeAsHighest(Key key) {
        key.coordinateType = Vector.CoordinateType.BFLOAT16;
        key.dimensions = VectorValue.MAX_VECTOR_DIMENSIONS + 1;
    }

    @Override
    public int compare(Key o1, Key o2) {
        if (o1.coordinateType != o2.coordinateType) {
            // CoordinateType can be null if we're reading rubbish inside a shouldRetry loop.
            if (o1.coordinateType == null) {
                return -1;
            }
            if (o2.coordinateType == null) {
                return 1;
            }
            return Byte.compare(
                    vectorCoordinateTypeCode(o1.coordinateType), vectorCoordinateTypeCode(o2.coordinateType));
        }
        return Integer.compare(o1.dimensions, o2.dimensions);
    }

    private static Vector.CoordinateType vectorCoordinateType(PageCursor cursor, byte coordinateType) {
        return VectorValue.vectorCoordinateType(
                badCoordinateType -> cursor.setCursorException("Unknown coordinate type: " + badCoordinateType),
                coordinateType);
    }
}
