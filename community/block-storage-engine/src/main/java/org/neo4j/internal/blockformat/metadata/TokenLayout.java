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
package org.neo4j.internal.blockformat.metadata;

import org.neo4j.index.internal.gbptree.DynamicSizeUtil;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;

/**
 * Value Format:
 * [HEADER][DATA]
 *
 * HEADER:
 * [0000,0000][nnnn,pflc][dddd,dddd][dddd,dddd]
 * p: is partitioned token
 *  if p:1
 *     n: number of partitions
 *     f: first partition
 *     l: last partition
 *     c: next partition is consecutive (id + 1) // Should always be 1
 * d: data length
 */
class TokenLayout extends Layout.Adapter<TokenKey, TokenValue> {
    static final int BYTES_PER_PARTITION = DynamicSizeUtil.keyValueSizeCapFromPageSize(PageCache.PAGE_SIZE)
            - Integer.BYTES /*Key size*/
            - Integer.BYTES /*Value header size*/;
    static final int MAX_PARTITIONS = 15;
    private static final int DATA_LENGTH_MASK = 0xFFFF;
    private static final int NUMBER_OF_PARTITIONS_MASK = 0xF0_0000;
    private static final int NUMBER_OF_PARTITIONS_SHIFT = 20;
    private static final int IS_PARTITIONED_MASK = 0x8_0000;
    private static final int IS_FIRST_PARTITION_MASK = 0x4_0000;
    private static final int IS_LAST_PARTITION_MASK = 0x2_0000;
    private static final int IS_NEXT_CONSECUTIVE_PARTITION_MASK = 0x1_0000;

    TokenLayout() {
        super(false, 5383432312L, 0, 0);
    }

    @Override
    public TokenKey newKey() {
        return new TokenKey();
    }

    @Override
    public TokenKey copyKey(TokenKey key, TokenKey into) {
        into.set(key.id);
        return into;
    }

    @Override
    public TokenValue newValue() {
        return new TokenValue();
    }

    @Override
    public int keySize(TokenKey tokenKey) {
        return Integer.BYTES;
    }

    @Override
    public int valueSize(TokenValue tokenValue) {
        return Integer.BYTES + tokenValue.nameBytes.length;
    }

    @Override
    public void writeKey(PageCursor cursor, TokenKey key) {
        cursor.putInt(key.id);
    }

    @Override
    public void writeValue(PageCursor cursor, TokenValue value) {
        int header = value.nameBytes.length & DATA_LENGTH_MASK;
        if (value.isPartitioned) {
            assert value.numberOfPartitions > 1 && value.numberOfPartitions <= MAX_PARTITIONS;
            header |= IS_PARTITIONED_MASK;
            header |= value.numberOfPartitions << NUMBER_OF_PARTITIONS_SHIFT;
            header |= value.isFirstPartition ? IS_FIRST_PARTITION_MASK : 0;
            header |= value.isLastPartition ? IS_LAST_PARTITION_MASK : 0;
            header |= value.nextPartitionIsConsecutive ? IS_NEXT_CONSECUTIVE_PARTITION_MASK : 0;
        }
        cursor.putInt(header);
        cursor.putBytes(value.nameBytes);
    }

    @Override
    public void readKey(PageCursor cursor, TokenKey into, int keySize) {
        into.set(cursor.getInt());
    }

    @Override
    public void readValue(PageCursor cursor, TokenValue into, int valueSize) {
        int header = cursor.getInt();
        int length = header & DATA_LENGTH_MASK;
        byte[] nameBytes = new byte[length];
        cursor.getBytes(nameBytes);
        if ((header & IS_PARTITIONED_MASK) != 0) {
            into.setPartitioned(
                    nameBytes,
                    (header & NUMBER_OF_PARTITIONS_MASK) >>> NUMBER_OF_PARTITIONS_SHIFT,
                    (header & IS_FIRST_PARTITION_MASK) != 0,
                    (header & IS_LAST_PARTITION_MASK) != 0,
                    (header & IS_NEXT_CONSECUTIVE_PARTITION_MASK) != 0);
        } else {
            into.set(nameBytes);
        }
    }

    @Override
    public void initializeAsLowest(TokenKey key) {
        key.id = Integer.MIN_VALUE;
    }

    @Override
    public void initializeAsHighest(TokenKey key) {
        key.id = Integer.MAX_VALUE;
    }

    @Override
    public int compare(TokenKey o1, TokenKey o2) {
        return o1.compareTo(o2);
    }
}
