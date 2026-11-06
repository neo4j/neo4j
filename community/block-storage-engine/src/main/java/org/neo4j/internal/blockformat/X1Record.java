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

import static org.neo4j.internal.blockformat.BlockConstants.NULL;

import java.io.IOException;
import java.util.Objects;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.memory.MemoryTracker;

public class X1Record {
    public static final int HEADER_SIZE = 1;
    public static final int XD_ID_SIZE = 6;
    public static final byte FLAG_IN_USE = (byte) 0x80;
    public static final byte FLAG_HAS_XD = (byte) 0x40;

    private long id;
    private boolean inUse;
    private final BlockByteBuffer data;
    private BlockFormatVersion version;
    private long xdId;

    private X1Record(BlockByteBuffer data) {
        this.data = data;
    }

    static X1Record create(int x1RecordSize) {
        // Allocate enough for maximum payload
        return new X1Record(BlockByteBuffer.allocate(x1RecordSize - HEADER_SIZE));
    }

    // Initializes from payload, no x1 header
    static X1Record fromData(long id, BlockFormatVersion version, byte[] data, DynamicRecord xd) {
        var x1 = new X1Record(BlockByteBuffer.wrap(data));
        x1.id = id;
        x1.inUse = true;
        x1.version = version;
        x1.xdId = xd != null ? xd.id() : NULL;
        return x1;
    }

    public long id() {
        return id;
    }

    public boolean inUse() {
        return inUse;
    }

    public boolean hasXd() {
        return xdId != NULL;
    }

    public long xdId() {
        return xdId;
    }

    public BlockFormatVersion version() {
        return version;
    }

    public BlockByteBuffer data() {
        data.position(0);
        return data;
    }

    void read(long id, PageCursor cursor, int pageOffset, int recordUnitSize, BlockLayoutVersion blockLayoutVersion)
            throws IOException {
        this.id = id;
        do {
            data.clear().limit(0);
            cursor.setOffset(pageOffset);
            var header = readRecordHeader(cursor);
            inUse = inUse(header);
            version = blockLayoutVersion.versionOrUnknown(header);
            var hasXd = hasXd(header);
            if (inUse) {
                if (!blockLayoutVersion.validVersion(version)) {
                    cursor.setCursorException(
                            version + " is not a valid version. Id: " + id + ", offset: " + cursor.getOffset());
                    continue;
                }
                if (hasXd) {
                    xdId = Bytes.get6BLong(cursor);
                    int dataSizeWithXd = recordUnitSize - HEADER_SIZE - XD_ID_SIZE;
                    cursor.getBytes(data.array(), 0, dataSizeWithXd);
                    data.limit(dataSizeWithXd);
                } else {
                    xdId = NULL;
                    int dataSizeWithoutXd = recordUnitSize - HEADER_SIZE;
                    cursor.getBytes(data.array(), 0, dataSizeWithoutXd);
                    data.limit(dataSizeWithoutXd);
                }
            }
        } while (cursor.shouldRetry());
        PageCursorUtil.checkPageCursorAfterInteraction(cursor, id);
    }

    static byte readRecordHeader(PageCursor cursor) {
        return cursor.getByte();
    }

    public static void write(BlockFormatVersion version, long xdId, byte[] data, int dataLength, PageCursor cursor) {
        var header = (byte) (FLAG_IN_USE | version.versionByte);
        if (xdId != NULL) {
            header |= FLAG_HAS_XD;
            cursor.putByte(header);
            Bytes.put6BLong(cursor, xdId);
        } else {
            cursor.putByte(header);
        }
        cursor.putBytes(data, 0, dataLength);
    }

    static void delete(BlockFormatVersion version, PageCursor cursor) {
        // implicitly not in use, saving a few bytecode ops
        // ~FLAG_IN_USE & version.versionByte
        cursor.putByte(version.versionByte);
    }

    public void reset(long id) {
        this.id = id;
        inUse = false;
        xdId = NULL;
        data.clear().limit(0);
    }

    static boolean inUse(byte header) {
        return (header & FLAG_IN_USE) != 0;
    }

    static boolean inUse(PageCursor cursor) throws IOException {
        boolean isInUse;
        cursor.mark();
        do {
            cursor.setOffsetToMark();
            isInUse = X1Record.inUse(readRecordHeader(cursor));
        } while (cursor.shouldRetry());
        cursor.checkAndClearCursorException();
        return isInUse;
    }

    static boolean hasXd(byte header) {
        return (header & FLAG_HAS_XD) != 0;
    }

    public static long readDynamicId(PageCursor cursor) {
        return Bytes.get6BLong(cursor);
    }

    public void throwIfNotInUse() {
        if (!inUse()) {
            throw new IllegalStateException("Record[" + id + "] should have existed");
        }
    }

    @Override
    public X1Record clone() {
        var clone = new X1Record(BlockByteBuffer.allocate(data.capacity()));
        clone.id = id;
        clone.inUse = inUse;
        clone.version = version;
        clone.xdId = xdId;
        clone.data.put(data.array());
        clone.data.position(0);
        return clone;
    }

    @Override
    public String toString() {
        return String.format(
                "X1Record[%d]: %s",
                id, inUse ? String.format("ver: %s, xdId: %d, data: %s", version, xdId, data) : "<not in use>");
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        var other = (X1Record) o;
        return id == other.id
                && inUse == other.inUse
                && version == other.version
                && xdId == other.xdId
                && Objects.equals(data, other.data);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, inUse, version, xdId, data);
    }

    static byte[] maybeCopyX1Data(BlockByteBuffer buffer, boolean includeData, MemoryTracker memoryTracker) {
        if (!includeData) {
            return null;
        }
        var readOnly = buffer.asReadOnlyBuffer();
        readOnly.rewind();
        memoryTracker.allocateHeap(readOnly.limit());
        byte[] result = new byte[readOnly.limit()];
        readOnly.get(result);
        return result;
    }
}
