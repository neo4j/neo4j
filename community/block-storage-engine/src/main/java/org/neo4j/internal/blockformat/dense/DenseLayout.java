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
package org.neo4j.internal.blockformat.dense;

import static org.neo4j.internal.blockformat.VByte.decodeIntValue;
import static org.neo4j.internal.blockformat.VByte.decodeLongValue;
import static org.neo4j.internal.blockformat.VByte.encodeIntValue;
import static org.neo4j.internal.blockformat.VByte.encodeLongValue;

import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.internal.blockformat.BlockLayoutVersion;
import org.neo4j.io.pagecache.PageCursor;

public class DenseLayout extends Layout.Adapter<DenseKey, DenseValue> {
    private final BlockLayoutVersion blockLayoutVersion;

    public DenseLayout(BlockLayoutVersion blockLayoutVersion) {
        super(false, 989898, 0, 1);
        this.blockLayoutVersion = blockLayoutVersion;
    }

    @Override
    public DenseKey newKey() {
        return new DenseKey();
    }

    @Override
    public DenseKey copyKey(DenseKey key, DenseKey into) {
        into.typeId = key.typeId;
        into.directionBits = key.directionBits;
        into.compactRelationshipId = key.compactRelationshipId;
        into.neighbourNodeId = key.neighbourNodeId;
        into.headerByte = key.headerByte;
        into.cachedKeySize = key.cachedKeySize;
        return into;
    }

    @Override
    public DenseValue newValue() {
        return new DenseValue();
    }

    @Override
    public int keySize(DenseKey key) {
        return key.getOrCalculateSize();
    }

    @Override
    public int valueSize(DenseValue value) {
        return DenseStoreUtil.valueSize(value);
    }

    @Override
    public void writeKey(PageCursor cursor, DenseKey key) {
        key.getOrCalculateSize();
        cursor.putByte(key.headerByte);
        encodeIntValue(key.typeId, cursor);
        encodeLongValue(key.neighbourNodeId, cursor);
        encodeLongValue(key.compactRelationshipId, cursor);
    }

    @Override
    public void readKey(PageCursor cursor, DenseKey into, int keySize) {
        into.headerByte = cursor.getByte();
        into.typeId = decodeIntValue((byte) (into.headerByte & 0x3), cursor);
        into.neighbourNodeId = decodeLongValue((byte) ((into.headerByte >>> 2) & 0x3), cursor);
        into.compactRelationshipId = decodeLongValue((byte) ((into.headerByte >>> 4) & 0x3), cursor);
        into.directionBits = (into.headerByte >>> 6) & 0x3;
        into.cachedKeySize = keySize;
    }

    @Override
    public void writeValue(PageCursor cursor, DenseValue value) {
        DenseStoreUtil.writeValue(cursor, value);
    }

    @Override
    public void readValue(PageCursor cursor, DenseValue into, int valueSize) {
        DenseStoreUtil.readValue(cursor, into, valueSize, blockLayoutVersion);
    }

    @Override
    public void initializeAsLowest(DenseKey key) {
        key.typeId = Integer.MIN_VALUE;
    }

    @Override
    public void initializeAsHighest(DenseKey key) {
        key.typeId = Integer.MAX_VALUE;
    }

    @Override
    public int compare(DenseKey o1, DenseKey o2) {
        int typeIdComparison = Integer.compare(o1.typeId, o2.typeId);
        if (typeIdComparison != 0) {
            return typeIdComparison;
        }
        int directionComparison = DenseStoreUtil.compareDirectionBits(o1.directionBits, o2.directionBits);
        if (directionComparison != 0) {
            return directionComparison;
        }
        int neighbourComparison = Long.compare(o1.neighbourNodeId, o2.neighbourNodeId);
        if (neighbourComparison != 0) {
            return neighbourComparison;
        }
        return Long.compare(o1.compactRelationshipId, o2.compactRelationshipId);
    }
}
