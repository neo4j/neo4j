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

import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;

/**
 * <pre>
 *
 * Format of nodes relationship record
 *
 * X1HEADER:
 * [-Drr,rrrr]
 * D: has dense relationships
 * r: relationship data size (0 = no relationships)
 *
 * XDHEADER:
 * <rec.head.><    data header     >
 * [isss,ssss][  rr,rrrr][rrrr,rrrr]
 * i: in use
 * s: size of this id allocation, i.e. how many IDs it has (1-based)
 * r: relationships
 *
 * <pre/>
 */
public final class NodeRelsFormat {
    public static final int X1_RELATIONSHIP_DATA_HEADER_SIZE = 1;
    public static final int XD_RELATIONSHIP_DATA_HEADER_SIZE = 2;
    private static final int XD_HEADER_HAS_TOMBSTONES = 1 << 15;
    private static final int X1_HEADER_HAS_TOMBSTONES = 0b1000_0000;
    private static final int X1_HEADER_MAY_HAVE_DENSE = 0b0100_0000;
    private static final int X1_HEADER_RELATIONSHIPS_SIZE_MASK = 0b0011_1111;

    public static byte readRelationshipX1DataHeader(BlockByteBuffer buffer) {
        return buffer.get();
    }

    static byte readRelationshipX1DataHeader(PageCursor cursor) {
        return cursor.getByte();
    }

    public static void writeRelationshipX1DataHeader(
            BlockByteBuffer buffer, int relsSize, boolean mayHaveDense, boolean hasTombstones) {
        if (relsSize > X1_HEADER_RELATIONSHIPS_SIZE_MASK) {
            throw new IllegalArgumentException("Relationships size " + relsSize + " doesn't fit the X1 data header");
        }
        byte header = (byte) (relsSize
                | (mayHaveDense ? X1_HEADER_MAY_HAVE_DENSE : 0)
                | (hasTombstones ? X1_HEADER_HAS_TOMBSTONES : 0));
        buffer.put(header);
    }

    public static int relationshipX1HeaderRelationshipsSize(byte header) {
        return header & X1_HEADER_RELATIONSHIPS_SIZE_MASK;
    }

    public static boolean relationshipX1DataHeaderMayHaveDense(byte header) {
        return (header & X1_HEADER_MAY_HAVE_DENSE) != 0;
    }

    public static boolean relationshipX1DataHeaderHasTombstones(byte header) {
        return (header & X1_HEADER_HAS_TOMBSTONES) != 0;
    }

    public static void writeRelationshipXDDataHeader(BlockByteBuffer buffer, short xdDataHeader) {
        buffer.putShort(xdDataHeader);
    }

    public static short readRelationshipXDDataHeader(BlockByteBuffer buffer) {
        return buffer.getShort();
    }

    public static short readRelationshipXDDataHeader(PageCursor cursor) {
        return cursor.getShort();
    }

    public static short buildRelationshipXDDataHeader(int relsSize, boolean hasTombstones) {
        assert relsSize < Short.MAX_VALUE;
        assert relsSize == relationshipXDHeaderRelationshipsSize((short) relsSize);
        return (short) (relsSize | (hasTombstones ? XD_HEADER_HAS_TOMBSTONES : 0));
    }

    public static int relationshipXDHeaderRelationshipsSize(short header) {
        return (header & 0xffff) & (~XD_HEADER_HAS_TOMBSTONES);
    }

    public static boolean relationshipXDDataHeaderHasTombstones(short header) {
        return ((header & 0xffff) & XD_HEADER_HAS_TOMBSTONES) != 0;
    }

    public static int x1RelTypeFilterPosition(byte x1DataHeader) {
        return X1_RELATIONSHIP_DATA_HEADER_SIZE + relationshipX1HeaderRelationshipsSize(x1DataHeader);
    }

    public static int x1RelationshipDataSizeWithoutXd(int x1RelationshipRecordUnitSize) {
        return x1RelationshipRecordUnitSize - X1Record.HEADER_SIZE - X1_RELATIONSHIP_DATA_HEADER_SIZE;
    }

    public static int x1RelationshipDataSizeWithXd(int x1RelationshipRecordUnitSize) {
        return x1RelationshipDataSizeWithoutXd(x1RelationshipRecordUnitSize) - X1Record.XD_ID_SIZE;
    }

    public static Reader reader(Stores.InternalRecordSizes recordSizes) {
        return new Reader(recordSizes, false);
    }

    public static Reader restrictedSparseRelationshipsReader() {
        return new Reader(null, true);
    }

    public static class Reader {
        private final Stores.InternalRecordSizes recordSizes;
        private final boolean restrictReadingToSparseRelationships;
        X1Record x1;
        DynamicRecord xd;
        RelationshipTypeBloomFilter filter;
        private BlockByteBuffer sparseTypes;
        private BlockByteBuffer tombstones;

        private Reader(Stores.InternalRecordSizes recordSizes, boolean restrictReadingToSparseRelationships) {
            this.recordSizes = recordSizes;
            this.restrictReadingToSparseRelationships = restrictReadingToSparseRelationships;
        }

        public void initialize(X1Record x1) {
            this.x1 = x1;
            this.sparseTypes = null;
            this.tombstones = null;
            this.filter = null;
            this.xd = null;
            if (x1 != null) {
                loadedX1();
            }
        }

        public void initialize(X1Record x1, DynamicRecord xd) {
            initialize(x1);
            if (xd != null) {
                this.xd = xd;
                loadedXd();
            }
        }

        private void loadedX1() {
            assert sparseTypes == null;
            var buffer = x1.data();

            var header = readRelationshipX1DataHeader(buffer);
            int relsSize = relationshipX1HeaderRelationshipsSize(header);
            if (relsSize > 0) {
                sparseTypes = BlockByteBuffer.wrap(buffer.array(), buffer.position(), relsSize);
                buffer.position(buffer.position() + relsSize);
            }
            if (!restrictReadingToSparseRelationships) {
                if (relationshipX1DataHeaderMayHaveDense(header)) {
                    if (filter == null) {
                        filter = RelationshipTypeBloomFilter.empty(recordSizes.relationshipTypeBloomFilterNumLongs);
                    }
                    filter.deserialize(buffer);
                }
                if (relationshipX1DataHeaderHasTombstones(header) && recordSizes != null) {
                    var tombstonesSize = buffer.limit() - buffer.position();
                    tombstones = BlockByteBuffer.wrap(buffer.array(), buffer.position(), tombstonesSize);
                }
            }
        }

        private void loadedXd() {
            // Note that x1 might be null when used from applier and the command have no x1.
            assert x1 == null || (x1.xdId() != BlockConstants.NULL && x1.xdId() == xd.id);
            assert sparseTypes == null;
            var buffer = xd.data;
            buffer.position(0);
            short header = readRelationshipXDDataHeader(buffer);
            var x1Pointer = DynamicRecord.readOwnerId(buffer);
            assert x1 == null || x1Pointer == x1.id();
            int relsSize = relationshipXDHeaderRelationshipsSize(header);
            if (relsSize > 0) {
                sparseTypes = BlockByteBuffer.wrap(buffer.array(), buffer.position(), relsSize);
                buffer.position(buffer.position() + relsSize);
            }
            var hasTombstones = relationshipXDDataHeaderHasTombstones(header);
            if (hasTombstones) {
                var tombstonesSize = buffer.limit() - buffer.position();
                tombstones = BlockByteBuffer.wrap(buffer.array(), buffer.position(), tombstonesSize);
                buffer.position(buffer.position() + tombstonesSize);
            }
        }

        // Makes sure that dynamic record is loaded if x1 references one.
        public void ensureXdLoaded(DynamicStore store, StoreCursors storeCursors, MemoryTracker memoryTracker) {
            if (xd != null || !x1.hasXd()) {
                return;
            }
            xd = DynamicRecord.read(store, x1.xdId(), storeCursors, memoryTracker);
            loadedXd();
        }

        void ensureXdLoadedInto(DynamicStore store, StoreCursors storeCursors, DynamicRecord providedXd) {
            if (xd != null || !x1.hasXd()) {
                return;
            }
            providedXd.read(store, x1.xdId(), storeCursors);
            xd = providedXd;
            loadedXd();
        }

        public X1Record x1() {
            return x1;
        }

        public DynamicRecord xd() {
            return xd;
        }

        public long xdId() {
            return x1.xdId();
        }

        public RelationshipTypeBloomFilter getDenseTypesFilter() {
            assert !restrictReadingToSparseRelationships;
            return filter;
        }

        public BlockByteBuffer getSparseTypesBufferFromLoaded() {
            return sparseTypes;
        }

        public BlockByteBuffer getTombstonesBuffer() {
            assert !restrictReadingToSparseRelationships;
            return tombstones;
        }
    }
}
