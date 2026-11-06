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
package org.neo4j.internal.blockformat.huge;

import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion;
import org.neo4j.io.pagecache.PageCursor;

class HugeEntityStoreUtil {
    private HugeEntityStoreUtil() {}

    static int valueSize(HugeEntityValue value) {
        if (value.data != null && value.data.limit() > 0) {
            return BlockFormatVersion.SIZE + value.data.limit();
        }
        return 0;
    }

    static void writeValue(PageCursor cursor, HugeEntityValue value) {
        int limit = value.data != null ? value.data.limit() : 0;
        if (limit > 0) {
            cursor.putByte(value.version.versionByte);
            cursor.putBytes(value.data.array(), value.data.arrayOffset(), value.data.limit());
        }
    }

    static void readValue(
            PageCursor cursor, HugeEntityValue into, int valueSize, BlockLayoutVersion blockLayoutVersion) {
        if (valueSize > 0 && (into.data == null || into.data.capacity() < valueSize)) {
            into.data = BlockByteBuffer.wrap(new byte[valueSize]);
        }
        if (valueSize == 0) {
            into.data = null;
            return;
        }
        into.data.clear();
        var versionByte = cursor.getByte();
        into.version = blockLayoutVersion.versionOrUnknown(versionByte);
        if (!blockLayoutVersion.validVersion(into.version)) {
            cursor.setCursorException(into.version + " (byte value " + versionByte + ") is not a valid version for "
                    + blockLayoutVersion);
            return;
        }
        var dataSize = valueSize - BlockFormatVersion.SIZE;
        cursor.getBytes(into.data.array(), into.data.arrayOffset(), dataSize);
        into.data.position(dataSize);
        into.data.flip();
    }
}
