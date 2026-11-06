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
import java.util.Iterator;
import java.util.List;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueData;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueRecord;
import org.neo4j.internal.id.IdType;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.string.Mask;

public record BigPropertyValueRecord(long id, int idSize, byte specificFormatVersion, BlockByteBuffer buffer)
        implements NonInlineValueRecord {
    static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(BigPropertyValueRecord.class);

    @Override
    public String toString() {
        return this.toString(Mask.NO);
    }

    @Override
    public String toString(Mask mask) {
        String dataString;
        if (buffer == null) {
            dataString = "<null>";
        } else {
            dataString = Arrays.toString(Arrays.copyOf(buffer.array(), min(100, buffer.limit())));
            if (buffer.limit() > 100) {
                dataString += "...";
            }
        }
        return format(
                "BigPropertyValueRecord{%d, idSize:%d, specificFormatVersion:%s, data:%s}",
                id, idSize, specificFormatVersion, mask.filter(dataString));
    }

    public record BigPropertyValueRecords(List<BigPropertyValueRecord> records)
            implements NonInlineValueData, Iterable<BigPropertyValueRecord> {
        @Override
        public long id() {
            return records.getFirst().id;
        }

        @Override
        public IdType idType() {
            return BlockStoreIdType.BIG_PROPERTY_VALUE;
        }

        @Override
        public byte specificFormatVersion() {
            return records.getFirst().specificFormatVersion;
        }

        @Override
        public Iterator<BigPropertyValueRecord> iterator() {
            return records.iterator();
        }
    }

    @FunctionalInterface
    public interface BigPropertyValueCreations {
        BigPropertyValueCreations NO_CREATIONS = record -> {};

        void create(BigPropertyValueRecord record);

        default void create(BigPropertyValueRecords records) {
            for (final BigPropertyValueRecord record : records) {
                create(record);
            }
        }
    }

    @FunctionalInterface
    public interface BigPropertyValueDeletions {
        BigPropertyValueDeletions NO_DELETIONS = (id, memoryTracker) -> {};

        void delete(long id, MemoryTracker memoryTracker);
    }
}
