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

import java.io.IOException;
import java.util.Objects;
import org.neo4j.io.pagecache.PageCursor;

public class RelationshipIdMapRecord {
    static final int SIZE = 16;
    private static final long NODE_ID_SIZE_MASK = 0x0000_FFFF_FFFF_FFFFL;
    private static final int NODE_ID_SIZE = Long.SIZE - Long.numberOfLeadingZeros(NODE_ID_SIZE_MASK);
    private static final long IN_USE_MASK = 0x8000_0000_0000_0000L;
    private static final long SOURCE_MASK = 0x3FFF_FFFF_FFFF_C000L;
    private static final int SOURCE_SHIFT = 14;
    private static final long TARGET_MASK_HIGH = 0x0000_0000_0000_3FFFL;
    private static final int TARGET_MASK_HIGH_SHIFT = NODE_ID_SIZE - SOURCE_SHIFT;
    private static final long TARGET_MASK_LOW = 0xFFFF_FFFF_C000_0000L;
    private static final int TARGET_MASK_LOW_SHIFT = 30;
    private static final long TYPE_MASK = 0x0000_0000_3FFF_FFFFL;

    private boolean inUse;
    private long sourceNode;
    private long targetNode;
    private int relationshipType;
    private long id;

    public boolean inUse() {
        return inUse;
    }

    public long sourceNode() {
        return sourceNode;
    }

    public long targetNode() {
        return targetNode;
    }

    public int relationshipType() {
        return relationshipType;
    }

    long id() {
        return id;
    }

    public void init(long id, boolean inUse, long sourceNode, long targetNode, int relationshipType) {
        this.id = id;
        this.inUse = inUse;
        this.sourceNode = sourceNode;
        this.targetNode = targetNode;
        this.relationshipType = relationshipType;
    }

    void read(PageCursor cursor, long id) throws IOException {
        long high;
        long low;
        cursor.mark();
        do {
            cursor.setOffsetToMark();
            high = cursor.getLong();
            low = cursor.getLong();
        } while (cursor.shouldRetry());
        decode(high, low);
        this.id = id;
    }

    void write(PageCursor cursor) {
        cursor.putLong(encodeHigh());
        cursor.putLong(encodeLow());
    }

    static void delete(PageCursor cursor) {
        int offset = cursor.getOffset();
        long msb = cursor.getLong();
        cursor.putLong(offset, msb & ~IN_USE_MASK);
    }

    private long encodeHigh() {
        assertLimits(sourceNode, targetNode, relationshipType);
        return (inUse ? IN_USE_MASK : 0) | sourceNode << SOURCE_SHIFT | targetNode >>> TARGET_MASK_HIGH_SHIFT;
    }

    private long encodeLow() {
        assertLimits(sourceNode, targetNode, relationshipType);
        return targetNode << TARGET_MASK_LOW_SHIFT | relationshipType;
    }

    static boolean inUse(long high) {
        return (high & IN_USE_MASK) != 0;
    }

    // 16B = 128b
    // [HEADER 2b][SOURCE NODE 48b][TARGET NODE 48b][RELATIONSHIP TYPE 30b]
    private void decode(long high, long low) {
        inUse = inUse(high);
        sourceNode = (high & SOURCE_MASK) >>> SOURCE_SHIFT;
        targetNode =
                (high & TARGET_MASK_HIGH) << TARGET_MASK_HIGH_SHIFT | (low & TARGET_MASK_LOW) >>> TARGET_MASK_LOW_SHIFT;
        relationshipType = (int) (low & TYPE_MASK);
    }

    private static void assertLimits(long sourceNode, long targetNode, int relationshipType) {
        assert (sourceNode & ~NODE_ID_SIZE_MASK) == 0 : "Source node id size limit";
        assert (targetNode & ~NODE_ID_SIZE_MASK) == 0 : "Target node id size limit";
        assert (relationshipType & ~TYPE_MASK) == 0 : "Relationship type size limit";
    }

    @Override
    public int hashCode() {
        return Objects.hash(inUse, sourceNode, targetNode, relationshipType);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        var other = (RelationshipIdMapRecord) obj;
        return id == other.id
                && inUse == other.inUse
                && relationshipType == other.relationshipType
                && sourceNode == other.sourceNode
                && targetNode == other.targetNode;
    }

    @Override
    public String toString() {
        return String.format(
                "RelationshipIdMapRecord[%d, sourceNode:%d, targetNode:%d, relationshipType:%d, inUse:%b]",
                id, sourceNode, targetNode, relationshipType, inUse);
    }
}
