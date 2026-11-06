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

import static java.lang.Integer.min;
import static java.lang.String.format;

import java.util.Arrays;
import java.util.Objects;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;

public class DynamicRecord {
    public static final int OWNER_ID_SIZE = 6;

    long id;
    int idSize;
    boolean inUse;
    final BlockByteBuffer data;

    public DynamicRecord(long id, int idSize, boolean inUse, BlockByteBuffer data) {
        this.id = id;
        this.idSize = idSize;
        this.inUse = inUse;
        this.data = data;
    }

    public long id() {
        return id;
    }

    public int idSize() {
        return idSize;
    }

    public boolean inUse() {
        return inUse;
    }

    public BlockByteBuffer data() {
        assert inUse;
        return data;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        DynamicRecord that = (DynamicRecord) o;
        return id == that.id && idSize == that.idSize && inUse == that.inUse && Objects.equals(data, that.data);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, idSize, inUse, data);
    }

    @Override
    public String toString() {
        String dataString;
        if (data == null) {
            dataString = "<null>";
        } else {
            dataString = Arrays.toString(Arrays.copyOf(data.array(), min(data.limit(), 100)));
            if (data.limit() > 100) {
                dataString += "...";
            }
        }
        return format("XD{%d%s,idSize=%d, %s}", id, inUse ? "" : " UNUSED ", idSize, dataString);
    }

    public static void writeOwnerId(BlockByteBuffer buffer, long nodeId) {
        Bytes.put6BLong(buffer, nodeId);
    }

    static long readOwnerId(PageCursor cursor) {
        return Bytes.get6BLong(cursor);
    }

    public static long readOwnerId(BlockByteBuffer buffer) {
        return Bytes.get6BLong(buffer);
    }

    void read(DynamicStore store, long id, StoreCursors storeCursors) {
        if (!store.read(storeCursors, this, id)) {
            throw new IllegalStateException("Couldn't read dynamic record " + id + " it isn't in use");
        }
    }

    static DynamicRecord read(DynamicStore store, long id, StoreCursors storeCursors, MemoryTracker memoryTracker) {
        DynamicRecord record = store.read(storeCursors, id);
        if (record == null) {
            throw new IllegalStateException("Couldn't read dynamic record " + id + " it isn't in use");
        }
        // This tracks the allocation after the fact. To be able to track it before the actual allocation we would
        // need to let the store track it.
        memoryTracker.allocateHeap(record.data.capacity());
        return record;
    }

    static DynamicRecord copy(DynamicRecord source, boolean includeData, MemoryTracker memoryTracker) {
        if (source == null) {
            return null;
        }
        return new DynamicRecord(
                source.id, source.idSize, source.inUse, maybeCopyBuffer(source.data, includeData, memoryTracker));
    }

    static BlockByteBuffer maybeCopyBuffer(BlockByteBuffer buffer, boolean includeData, MemoryTracker memoryTracker) {
        if (!includeData) {
            return null;
        }
        memoryTracker.allocateHeap(BlockByteBuffer.estimateMemory(buffer.capacity()));
        return buffer.deepCopy();
    }
}
