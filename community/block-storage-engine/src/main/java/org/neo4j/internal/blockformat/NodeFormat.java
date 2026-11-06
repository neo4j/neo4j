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
 * New dynamic node record layout:
 *
 * X1HEADER:
 * [hdll,llll][lppp,pppp]
 * ... currently the X1 still lives in in the base store and using Record and all that so there will be a 1B header there ...
 * NOTE! in use flag is part of version (layout header), not data header
 * h: has huge properties
 * d: has link to dynamic bigger record
 * l: labels size (0 = no labels, MAX = has huge labels, because there isn't 63B available anyway)
 * p: properties size (0 = no properties)
 * NOTE: This header needs to be handled (read/write) as a short for correct endianness
 *
 * XDHEADER:
 * <rec.head.><         data header           >
 * [isss,ssss][llll,llll][lllp,pppp][pppp,pppp]
 * i: in use
 * s: size of this id allocation, i.e. how many IDs it has (1-based)
 * l: labels size
 * p: properties size
 *
 * <pre/>
 */
public final class NodeFormat {
    public static final int X1_NODE_DATA_HEADER_SIZE = 2;
    public static final int XD_NODE_DATA_HEADER_SIZE = 3;
    private static final int X1_HEADER_LABELS_SIZE_MASK = 0b111_1111;
    private static final int X1_HEADER_PROPERTIES_SIZE_MASK = 0b111_1111;
    private static final int X1_HEADER_LABELS_SIZE_SHIFT = 7;
    private static final int X1_HEADER_HAS_HUGE_PROPERTIES = 0b1000_0000_0000_0000;
    private static final int XD_HEADER_LABELS_SIZE_MASK = 0b111_1111_1111;
    private static final int XD_HEADER_PROPERTIES_SIZE_MASK = 0b1_1111_1111_1111;
    private static final int XD_HEADER_LABELS_SIZE_SHIFT = 13;
    static final int MAX_INLINED_LABEL_SIZE = XD_HEADER_LABELS_SIZE_MASK;
    static final int MAX_INLINED_PROPERTIES_SIZE = XD_HEADER_PROPERTIES_SIZE_MASK;
    // Combination of labelsSize bits (all 1's) meaning that labels reside in huge store
    static final int X1_HEADER_LABELS_SIZE_MARK_HUGE = X1_HEADER_LABELS_SIZE_MASK;
    // Combination of labelSize bits (all 1's - 1) meaning that the node has no labels at all
    // This is useful for avoiding label lookup loading XD for node w/o labels, but properties in XD
    static final int X1_HEADER_LABELS_SIZE_MARK_NONE = X1_HEADER_LABELS_SIZE_MARK_HUGE - 1;
    private static final int X1_HEADER_LABELS_SIZE_MAX_VALUE = X1_HEADER_LABELS_SIZE_MARK_NONE - 1;

    public static short readNodeX1DataHeader(PageCursor cursor) {
        return cursor.getShort();
    }

    public static short readNodeX1DataHeader(BlockByteBuffer buffer) {
        return buffer.getShort();
    }

    public static void writeNodeX1DataHeader(BlockByteBuffer buffer, short x1DataHeader) {
        buffer.putShort(x1DataHeader);
    }

    private static int extractX1HeaderLabelsSizeBits(short x1DataHeader) {
        return (x1DataHeader >>> X1_HEADER_LABELS_SIZE_SHIFT) & X1_HEADER_LABELS_SIZE_MASK;
    }

    public static int nodeX1HeaderLabelsSize(short x1DataHeader) {
        int size = extractX1HeaderLabelsSizeBits(x1DataHeader);
        return size < X1_HEADER_LABELS_SIZE_MARK_NONE ? size : 0;
    }

    public static int nodeX1HeaderPropertiesSize(short x1DataHeader) {
        return x1DataHeader & X1_HEADER_PROPERTIES_SIZE_MASK;
    }

    public static boolean nodeX1HeaderHasHugeProperties(short x1DataHeader) {
        return (x1DataHeader & X1_HEADER_HAS_HUGE_PROPERTIES) != 0;
    }

    public static boolean nodeX1HeaderHasHugeLabels(short x1DataHeader) {
        int size = extractX1HeaderLabelsSizeBits(x1DataHeader);
        return size == X1_HEADER_LABELS_SIZE_MARK_HUGE;
    }

    /**
     * @return {@code true} if the X1 header says that the node has any labels in X1/XD.
     * If {@code false} then an X1->XD node with {@link #nodeX1HeaderLabelsSize(short)} == 0
     * can skip looking in the XD record for labels.
     */
    public static boolean nodeX1HeaderNodeHasXLabels(short x1DataHeader) {
        int size = extractX1HeaderLabelsSizeBits(x1DataHeader);
        return size != X1_HEADER_LABELS_SIZE_MARK_NONE && size != X1_HEADER_LABELS_SIZE_MARK_HUGE;
    }

    public static short buildNodeX1DataHeader(
            int xLabelsSize,
            int xPropertiesSize,
            boolean hasHugeLabels,
            boolean hasHugeProperties,
            boolean nodeHasXLabels) {
        assert xLabelsSize <= X1_HEADER_LABELS_SIZE_MAX_VALUE : xLabelsSize;
        assert xPropertiesSize <= X1_HEADER_PROPERTIES_SIZE_MASK : xPropertiesSize;
        assert xLabelsSize == 0 || (xLabelsSize > 0 && !hasHugeLabels);
        assert xPropertiesSize == 0 || (xPropertiesSize > 0 && !hasHugeProperties);
        assert !nodeHasXLabels || !hasHugeLabels;
        int headerLabelsSize = hasHugeLabels
                ? X1_HEADER_LABELS_SIZE_MARK_HUGE
                : !nodeHasXLabels ? X1_HEADER_LABELS_SIZE_MARK_NONE : xLabelsSize;
        return (short) ((hasHugeProperties ? X1_HEADER_HAS_HUGE_PROPERTIES : 0)
                | headerLabelsSize << X1_HEADER_LABELS_SIZE_SHIFT
                | xPropertiesSize);
    }

    public static int readNodeXDDataHeader(PageCursor cursor) {
        return Bytes.get3BInt(cursor);
    }

    public static int readNodeXDDataHeader(BlockByteBuffer buffer) {
        return Bytes.get3BInt(buffer);
    }

    public static void writeNodeXDDataHeader(BlockByteBuffer buffer, int xDDataHeader) {
        Bytes.put3BInt(buffer, xDDataHeader);
    }

    public static int nodeXDHeaderLabelsSize(int xDDataHeader) {
        return (xDDataHeader >>> XD_HEADER_LABELS_SIZE_SHIFT) & XD_HEADER_LABELS_SIZE_MASK;
    }

    public static int nodeXDHeaderPropertiesSize(int xDDataHeader) {
        return xDDataHeader & XD_HEADER_PROPERTIES_SIZE_MASK;
    }

    public static int buildNodeXDDataHeader(int labelsSize, int propertiesSize) {
        assert labelsSize <= XD_HEADER_LABELS_SIZE_MASK : "labelsSize:" + labelsSize + " is too large";
        assert propertiesSize <= XD_HEADER_PROPERTIES_SIZE_MASK : "propertiesSize:" + propertiesSize + " is too large";
        return propertiesSize | (labelsSize << XD_HEADER_LABELS_SIZE_SHIFT);
    }

    public static int x1NodeDataSizeWithoutXd(int x1NodeRecordUnitSize) {
        return x1NodeRecordUnitSize - X1Record.HEADER_SIZE - X1_NODE_DATA_HEADER_SIZE;
    }

    public static int x1NodeDataSizeWithXd(int x1NodeRecordUnitSize) {
        return x1NodeDataSizeWithoutXd(x1NodeRecordUnitSize) - X1Record.XD_ID_SIZE;
    }

    // Provides access to properties and labels buffer.
    // Lazy loads dynamic record.
    public static class Reader {
        X1Record x1;
        DynamicRecord xd;
        private BlockByteBuffer properties;
        private BlockByteBuffer labels;
        private boolean propertiesInX1;
        private int xPropertiesSize;
        private boolean labelsInX1;
        private int xLabelsSize;
        boolean hasHugeProperties;
        boolean hasHugeLabels;

        public Reader() {}

        // Lazily read xd
        public Reader(X1Record x1) {
            initialize(x1, null);
        }

        public Reader(X1Record x1, DynamicRecord xd) {
            initialize(x1, xd);
        }

        public void initialize(X1Record x1, DynamicRecord xd) {
            this.x1 = x1;
            this.labels = null;
            this.properties = null;
            this.xLabelsSize = 0;
            this.xPropertiesSize = 0;
            if (x1 != null) {
                var x1Buffer = x1.data();
                var x1Header = readNodeX1DataHeader(x1Buffer);
                findBuffers(x1Buffer, nodeX1HeaderLabelsSize(x1Header), nodeX1HeaderPropertiesSize(x1Header), true, 0);
                hasHugeProperties = nodeX1HeaderHasHugeProperties(x1Header);
                hasHugeLabels = nodeX1HeaderHasHugeLabels(x1Header);
            }
            this.xd = xd;
            if (xd != null) {
                loadedXd();
            }
        }

        private void findBuffers(BlockByteBuffer buffer, int labelsSize, int propertiesSize, boolean isX1, int delta) {
            if (labelsSize > 0) {
                assert labels == null;
                assert xLabelsSize == 0;
                labels = buffer.slice(buffer.position() + delta, labelsSize);
                labelsInX1 = isX1;
                delta += labelsSize;
                xLabelsSize = labelsSize;
            }
            if (propertiesSize > 0) {
                assert properties == null;
                assert xPropertiesSize == 0;
                properties = buffer.slice(buffer.position() + delta, propertiesSize);
                propertiesInX1 = isX1;
                xPropertiesSize = propertiesSize;
            }
        }

        private void loadedXd() {
            var xdBuffer = xd.data.position(0);
            var xdHeader = readNodeXDDataHeader(xdBuffer);
            findBuffers(
                    xdBuffer,
                    nodeXDHeaderLabelsSize(xdHeader),
                    nodeXDHeaderPropertiesSize(xdHeader),
                    false,
                    DynamicRecord.OWNER_ID_SIZE);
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

        public long xdId() {
            return x1.xdId();
        }

        public DynamicRecord xd() {
            return xd;
        }

        public boolean areLabelsInX1() {
            return labelsInX1;
        }

        public boolean labelsFitInX1() {
            return labelsInX1 || (xLabelsSize == 0 && !hasHugeLabels);
        }

        public boolean propertiesFitInX1() {
            return propertiesInX1 || (xPropertiesSize == 0 && !hasHugeProperties);
        }

        // Return labels buffer from x1 or xd if it has been loaded.
        // This function will not try to load xd if there is one, and it hasn't been loaded.
        public BlockByteBuffer labelsBuffer() {
            if (labels != null) {
                labels.position(0);
            }
            return labels;
        }

        public boolean arePropertiesInX1() {
            return propertiesInX1;
        }

        // Return properties buffer from x1 or xd if it has been loaded.
        // This function will not try to load xd if there is one, and it hasn't been loaded.
        public BlockByteBuffer propertiesBuffer() {
            if (properties != null) {
                properties.position(0);
            }
            return properties;
        }
    }
}
