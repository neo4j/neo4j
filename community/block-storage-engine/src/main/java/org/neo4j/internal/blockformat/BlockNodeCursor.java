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

import static java.lang.Math.min;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.LabelsFormat.COMPACT_LABELS_FORMAT_MAX_SIZE;
import static org.neo4j.internal.blockformat.NodeFormat.MAX_INLINED_LABEL_SIZE;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderHasHugeLabels;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderHasHugeProperties;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderLabelsSize;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderPropertiesSize;
import static org.neo4j.internal.blockformat.NodeFormat.nodeXDHeaderLabelsSize;
import static org.neo4j.internal.blockformat.NodeFormat.nodeXDHeaderPropertiesSize;
import static org.neo4j.internal.blockformat.NodeFormat.readNodeXDDataHeader;
import static org.neo4j.internal.blockformat.PageCursorUtil.checkPageCursorAfterInteraction;
import static org.neo4j.internal.blockformat.X1Record.readRecordHeader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.ReadBuffer.PageCursorReadBuffer;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.AllNodeScan;
import org.neo4j.storageengine.api.Degrees;
import org.neo4j.storageengine.api.LongReference;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.Reference;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageRelationshipTraversalCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;

public class BlockNodeCursor implements StorageNodeCursor {
    private static final int MAX_REASONABLE_NUM_LABELS = MAX_INLINED_LABEL_SIZE * 2;
    private static final LabelsAndPropertiesMarker EMPTY_LABELS_AND_PROPERTIES_MARKER =
            new LabelsAndPropertiesMarker(null, false);

    private static final DataReader<Boolean, Integer, Void> HAS_LABEL_ACCESSOR = new DataReader<>() {
        @Override
        public Boolean read(
                Boolean result,
                long id,
                int labelsSize,
                int propertiesSize,
                ReadBuffer buffer,
                Integer lbl,
                Void ignore) {
            if (labelsSize > 0) {
                // Why instantiate a new reader here? Well, it turns out that hotspot will actually inline this
                // class
                // into this method and skip the instantiation and it's therefore faster to "instantiate" the reader
                // here locally than to have a shared instance in this cursor.
                LabelsFormat.Reader labelsReader = new LabelsFormat.Reader();
                labelsReader.initialize(buffer, labelsSize);
                while (labelsReader.next() && labelsReader.label() <= lbl) {
                    if (labelsReader.label() == lbl) {
                        return Boolean.TRUE;
                    }
                }
                return Boolean.FALSE;
            }
            return null;
        }

        @Override
        public Boolean readHugeLabels(
                Boolean result, long id, Stores stores, CursorContext cursorContext, Integer lbl) {
            return stores.hugeEntityStore.hasNodeLabel(id, lbl, cursorContext);
        }
    };

    private static final DataReader<Boolean, Void, Void> HAS_AT_LEAST_ONE_LABEL_ACCESSOR = new DataReader<>() {
        @Override
        public Boolean read(
                Boolean result,
                long id,
                int labelsSize,
                int propertiesSize,
                ReadBuffer buffer,
                Void extraData,
                Void extraData2) {
            return labelsSize > 0 ? Boolean.TRUE : null;
        }

        @Override
        public Boolean readHugeLabels(
                Boolean result, long id, Stores stores, CursorContext cursorContext, Void extraData) {
            return stores.hugeEntityStore.hasNodeLabels(id, cursorContext);
        }
    };

    private static final DataReader<Boolean, Stores, CursorContext> HAS_PROPERTIES_ACCESSOR = new DataReader<>() {
        @Override
        public Boolean read(
                Boolean result,
                long id,
                int labelsSize,
                int propertiesSize,
                ReadBuffer buffer,
                Stores stores,
                CursorContext cursorContext) {
            return propertiesSize > 0 ? Boolean.TRUE : null;
        }

        @Override
        public Boolean readHugeProperties(Boolean result, long id, Stores stores, CursorContext cursorContext) {
            return stores.hugeEntityStore.hasProperties(id, EntityType.NODE, cursorContext);
        }

        @Override
        public Boolean readHugeLabels(Boolean result, long id, Stores stores, CursorContext cursorContext, Stores x) {
            return stores.hugeEntityStore.hasNodeLabels(id, cursorContext);
        }
    };

    private static final DataReader<int[], Void, Void> LABELS_ACCESSOR = new DataReader<>() {
        @Override
        public int[] read(
                int[] result,
                long id,
                int labelsSize,
                int propertiesSize,
                ReadBuffer buffer,
                Void ignore1,
                Void ignore2) {
            if (labelsSize > 0) {
                // Why instantiate a new labelsReader here? Well, it turns out that hotspot will actually inline
                // this class
                // into this method and skip the instantiation and it's therefore faster to "instantiate" the
                // labelsReader
                // here locally than to have a shared instance in this cursor.
                LabelsFormat.Reader labelsReader = new LabelsFormat.Reader();
                int numLabels = labelsReader.initialize(buffer, labelsSize);
                if (numLabels > MAX_REASONABLE_NUM_LABELS || numLabels < 0) // at most 1 label per byte
                {
                    buffer.handleException("Invalid number of labels:" + numLabels);
                    return null;
                }
                int[] labels = new int[numLabels];
                int index = 0;
                while (labelsReader.next()) {
                    labels[index++] = labelsReader.label();
                }
                return index == numLabels ? labels : Arrays.copyOf(labels, index);
            }
            return null;
        }

        @Override
        public int[] readHugeLabels(int[] result, long nodeId, Stores stores, CursorContext cursorContext, Void x) {
            return stores.hugeEntityStore.readNodeLabels(nodeId, cursorContext);
        }
    };

    private static final DataReader<Boolean, StoragePropertyCursor, PropertySelection> PROPERTIES_ACCESSOR =
            new DataReader<>() {
                @Override
                public Boolean read(
                        Boolean result,
                        long id,
                        int labelsSize,
                        int propertiesSize,
                        ReadBuffer buffer,
                        StoragePropertyCursor propCursor,
                        PropertySelection selection) {
                    if (propertiesSize > 0) {
                        buffer.skip(labelsSize);
                        ((BlockPropertyCursor) propCursor)
                                .readPropertyValuesFrom(id, EntityType.NODE, selection, buffer);
                        return Boolean.TRUE;
                    }
                    propCursor.reset();
                    return null;
                }

                @Override
                public Boolean readHugeProperties(
                        Boolean result, long id, StoragePropertyCursor propCursor, PropertySelection selection) {
                    ((BlockPropertyCursor) propCursor).readHugePropertyValues(id, EntityType.NODE, selection);
                    return Boolean.TRUE;
                }
            };

    private static final DataReader<LabelsAndPropertiesMarker, StoragePropertyCursor, PropertySelection>
            LABELS_AND_PROPERTIES_ACCESSOR = new DataReader<>() {
                @Override
                public LabelsAndPropertiesMarker read(
                        LabelsAndPropertiesMarker result,
                        long id,
                        int labelsSize,
                        int propertiesSize,
                        ReadBuffer buffer,
                        StoragePropertyCursor extraData,
                        PropertySelection extraData2) {
                    if ((result == null || result.labels == null) && labelsSize > 0) {
                        var position = buffer.position();
                        var labels = LABELS_ACCESSOR.read(null, id, labelsSize, propertiesSize, buffer, null, null);
                        result = new LabelsAndPropertiesMarker(labels, result != null ? result.propertiesRead : false);
                        buffer.position(position);
                    }
                    if ((result == null || !result.propertiesRead) && propertiesSize > 0) {
                        PROPERTIES_ACCESSOR.read(null, id, labelsSize, propertiesSize, buffer, extraData, extraData2);
                        result = new LabelsAndPropertiesMarker(result != null ? result.labels : null, true);
                    }

                    return result;
                }

                @Override
                public LabelsAndPropertiesMarker readHugeProperties(
                        LabelsAndPropertiesMarker result,
                        long id,
                        StoragePropertyCursor cursor,
                        PropertySelection selection) {
                    PROPERTIES_ACCESSOR.readHugeProperties(null, id, cursor, selection);
                    return new LabelsAndPropertiesMarker(result != null ? result.labels : null, true);
                }

                @Override
                public LabelsAndPropertiesMarker readHugeLabels(
                        LabelsAndPropertiesMarker result,
                        long id,
                        Stores stores,
                        CursorContext cursorContext,
                        StoragePropertyCursor x) {
                    return new LabelsAndPropertiesMarker(
                            LABELS_ACCESSOR.readHugeLabels(null, id, stores, cursorContext, null),
                            result != null ? result.propertiesRead() : false);
                }

                @Override
                public boolean done(LabelsAndPropertiesMarker result) {
                    return result != null
                            && ((result.labels != null && result.propertiesRead)
                                    || result == EMPTY_LABELS_AND_PROPERTIES_MARKER);
                }
            };

    private final Stores stores;
    private final CursorAccessPatternTracer.ThreadAccess cursorAccessTracer;
    private final CursorAccessPatternTracer cursorAccessPatternTracer;
    private final StoreCursors storeCursors;
    private final CursorContext cursorContext;
    private final MemoryTracker memoryTracker;
    private final SharedStore x1Store;
    private final DynamicStore dynamicStore;
    private long singleId;
    private long highMark = NULL;
    private boolean inScan;
    private boolean scanningRange;
    private BlockRelationshipTraversalCursor relationshipsCursor;
    private PageCursor x1Cursor;
    private PageCursor dynamicCursor;
    private long currentNodeId = NULL;
    private final PageCursorReadBuffer wrappedX1BlockByteBuffer = new PageCursorReadBuffer();
    private final PageCursorReadBuffer wrappedDynamicBlockByteBuffer = new PageCursorReadBuffer();
    private final BlockLayoutVersion blockLayoutVersion;
    private RelationshipTypeBloomFilter relTypeFilter;
    private long x1HeaderAndLabelData;
    private boolean includeChangesFromThisTransaction = true;
    private final BlockCursorType cursorType;
    private boolean closed;

    public BlockNodeCursor(
            Stores stores,
            CursorAccessPatternTracer cursorAccessPatternTracer,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            MemoryTracker memoryTracker,
            BlockCursorType cursorType) {
        this.stores = stores;
        this.cursorAccessTracer = cursorAccessPatternTracer.access();
        this.cursorAccessPatternTracer = cursorAccessPatternTracer;
        this.storeCursors = storeCursors;
        this.cursorContext = cursorContext;
        this.memoryTracker = memoryTracker;
        this.x1Store = stores.x1Store;
        this.dynamicStore = stores.dynamicNodeStore;
        this.blockLayoutVersion = stores.layoutVersion();
        this.cursorType = cursorType;
    }

    /**
     * The main way to access underlying data pages and (eagerly) read data into something that can be returned our from the node cursor.
     * The read pattern is carefully designed and co-designed with how node updates are written to stores when applying node commands.
     * The store updates are made such that used pointer target is visible before the pointer and equivalently that pointer is removed
     * before pointer target is removed. This makes it possible to to make consistent reads by only relying on {@link PageCursor#shouldRetry()}.
     *
     * @param reader the reader which gets the data page and some header information served to it, which ever record it may come from.
     * @param defaultValue the default value to return if the node was concurrently deleted.
     * @param extraData the idea is to try to get rid of unnecessary lambda instantiation where the lambda may need one more parameter
     * that is contextual to the method call. If this method gets that parameter and passes it along to the reader the lambda can be
     * bound to the cursor instance instead of one per call.
     * @param <T> type of returned object.
     * @param <X> type of extract data object.
     * @return the read data in a form that is consumable outside the node cursor.
     */
    private <T, X, X2> T accessDataPage(
            DataReader<T, X, X2> reader, T defaultValue, X extraData, X2 extraData2, boolean onlyInterestedInLabels) {
        assert defaultValue != null;
        try {
            T result = null;
            long dynamicId = NULL;
            boolean forceRetry;
            int forcedRetries = 0;
            do {
                forceRetry = false;
                assert currentNodeId != NULL;
                if (!x1Store.node.positionCursor(x1Cursor, currentNodeId)) {
                    // Can this happen? The node id is outside existing pages. Must be a garbage read somewhere
                    throw new IOException("X1 page does not exist for node " + currentNodeId);
                }
                x1Cursor.mark();
                BlockFormatVersion version;
                short x1DataHeader = 0;
                do {
                    x1Cursor.setOffsetToMark();
                    byte layoutHeader = x1Cursor.getByte();
                    version = blockLayoutVersion.versionOrUnknown(layoutHeader);
                    if (!blockLayoutVersion.validVersion(version)) {
                        x1Cursor.setCursorException(version + " is not a valid version. Id: " + currentNodeId
                                + ", offset: " + x1Cursor.getOffset());
                        continue;
                    }
                    if (!X1Record.inUse(layoutHeader)) {
                        result = defaultValue;
                        continue;
                    }
                    dynamicId = X1Record.hasXd(layoutHeader) ? X1Record.readDynamicId(x1Cursor) : NULL;
                    x1DataHeader = NodeFormat.readNodeX1DataHeader(x1Cursor);
                    int labelsSize = nodeX1HeaderLabelsSize(x1DataHeader);
                    int propertiesSize = nodeX1HeaderPropertiesSize(x1DataHeader);
                    result = doDataRead(
                            null,
                            reader,
                            labelsSize,
                            propertiesSize,
                            x1Cursor,
                            wrappedX1BlockByteBuffer,
                            extraData,
                            extraData2);
                } while (x1Cursor.shouldRetry());
                checkPageCursorAfterInteraction(x1Cursor, currentNodeId);

                if (reader.done(result)) {
                    return result;
                }
                if (nodeX1HeaderHasHugeProperties(x1DataHeader)) {
                    result = reader.readHugeProperties(result, currentNodeId, extraData, extraData2);
                    if (reader.done(result)) {
                        return result;
                    }
                }
                if (nodeX1HeaderHasHugeLabels(x1DataHeader)) {
                    result = reader.readHugeLabels(result, currentNodeId, stores, cursorContext, extraData);
                    if (reader.done(result)) {
                        return result;
                    }
                }
                if (dynamicId == NULL
                        || onlyInterestedInLabels && !NodeFormat.nodeX1HeaderNodeHasXLabels(x1DataHeader)) {
                    return result != null ? result : defaultValue;
                }

                ensureDynamicCursor();
                if (!dynamicStore.positionCursor(dynamicCursor, dynamicId)) {
                    forceRetry = true;
                    // A forced X1->XD retry is very rare, happens when reading while applying X1->XD store changes,
                    // and the order in which records are applied requires only a single retry to get a consistent read.
                    // This upper limit here of consecutive retries is large enough that it's unreasonable that
                    // trying to read this link consistently this many times (implying a constant linkage change
                    // for this link in the store) is due to store changes, but rather indicates a corruption.
                    if (forcedRetries++ > 1_000) {
                        throw new RuntimeException(
                                "Unable to read consistent X1->XD link " + currentNodeId + "->" + dynamicId);
                    }
                    continue;
                }
                dynamicCursor.mark();
                dynamicCursor.clearCursorException();
                T xdReadResult = null;
                do {
                    dynamicCursor.setOffsetToMark();
                    byte recordHeader = dynamicCursor.getByte();
                    if ((recordHeader & DynamicStore.FLAG_IN_USE) == 0) {
                        dynamicCursor.setCursorException("XD not in use " + dynamicId);
                        continue;
                    }
                    int xdDataHeader = readNodeXDDataHeader(dynamicCursor);
                    long ownerId = DynamicRecord.readOwnerId(dynamicCursor);
                    if (ownerId != currentNodeId) {
                        dynamicCursor.setCursorException("Node " + currentNodeId + " is pointing to XD(" + dynamicId
                                + ") which has another owner " + ownerId);
                    }
                    int labelsSize = nodeXDHeaderLabelsSize(xdDataHeader);
                    int propertiesSize = nodeXDHeaderPropertiesSize(xdDataHeader);
                    xdReadResult = doDataRead(
                            result,
                            reader,
                            labelsSize,
                            propertiesSize,
                            dynamicCursor,
                            wrappedDynamicBlockByteBuffer,
                            extraData,
                            extraData2);
                } while (dynamicCursor.shouldRetry());
                result = xdReadResult;
            } while (forcedRetryAfterXDRead(forceRetry));
            checkPageCursorAfterInteraction(dynamicCursor, dynamicId);
            return result != null ? result : defaultValue;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private boolean forcedRetryAfterXDRead(boolean forceRetry) throws IOException {
        if (forceRetry || x1Cursor.shouldRetry()) {
            dynamicCursor.clearCursorException();
            return true;
        }
        return false;
    }

    private <T, X, X2> T doDataRead(
            T result,
            DataReader<T, X, X2> reader,
            int labelsSize,
            int propertiesSize,
            PageCursor cursor,
            PageCursorReadBuffer readBuffer,
            X extraData,
            X2 extraData2) {
        try {
            return reader.read(result, currentNodeId, labelsSize, propertiesSize, readBuffer, extraData, extraData2);
        } catch (Exception | AssertionError e) {
            cursor.setCursorException(
                    "Unknown and hopefully temporary bad read: " + (e.getMessage() != null ? e.getMessage() : e));
        }
        return null;
    }

    @Override
    public int[] labels() {
        cursorAccessTracer.registerNodeLabels();
        return readLabels(LABELS_ACCESSOR, EMPTY_INT_ARRAY, null);
    }

    @Override
    public boolean hasLabel(int label) {
        cursorAccessTracer.registerNodeLabels();
        return readLabels(HAS_LABEL_ACCESSOR, Boolean.FALSE, label);
    }

    @Override
    public boolean hasLabel() {
        cursorAccessTracer.registerNodeLabels();
        return readLabels(HAS_AT_LEAST_ONE_LABEL_ACCESSOR, Boolean.FALSE, null);
    }

    private <T, X, X2> T readLabels(DataReader<T, X, X2> reader, T defaultValue, X extraData) {
        assert ByteOrder.LITTLE_ENDIAN.equals(x1Cursor.getByteOrder());
        short dataHeader = dataHeaderFromX1Data(x1HeaderAndLabelData);
        int labelsSize = nodeX1HeaderLabelsSize(dataHeader);
        if (labelsSize == 0) {
            if (!NodeFormat.nodeX1HeaderNodeHasXLabels(dataHeader)
                    && !NodeFormat.nodeX1HeaderHasHugeLabels(dataHeader)) {
                return defaultValue;
            }
        } else if (labelsSize <= COMPACT_LABELS_FORMAT_MAX_SIZE) {
            ReadBuffer buffer = LabelsFormat.Reader.compactLabelBuffer(labelDataFromX1Data(x1HeaderAndLabelData));
            return reader.read(null, NULL, labelsSize, 0, buffer, extraData, null);
        }
        return accessDataPage(reader, defaultValue, extraData, null, true);
    }

    @Override
    public int[] labelsAndProperties(StoragePropertyCursor propertyCursor, PropertySelection selection) {
        var labelsAndMarker = accessDataPage(
                LABELS_AND_PROPERTIES_ACCESSOR, EMPTY_LABELS_AND_PROPERTIES_MARKER, propertyCursor, selection, false);
        boolean empty = labelsAndMarker == EMPTY_LABELS_AND_PROPERTIES_MARKER;
        if (empty || !labelsAndMarker.propertiesRead) {
            propertyCursor.reset();
        }
        return !empty && labelsAndMarker.labels != null ? labelsAndMarker.labels : EMPTY_INT_ARRAY;
    }

    @Override
    public long relationshipsReference() {
        return currentNodeId;
    }

    @Override
    public void relationships(
            StorageRelationshipTraversalCursor traversalCursor,
            RelationshipSelection selection,
            boolean includeChangesFromThisTransaction) {
        traversalCursor.init(entityReference(), relationshipsReference(), selection, includeChangesFromThisTransaction);
    }

    @Override
    public boolean supportsFastRelationshipsTo() {
        return true;
    }

    @Override
    public void relationshipsTo(
            StorageRelationshipTraversalCursor traversalCursor,
            RelationshipSelection selection,
            long neighbourNodeReference) {
        BlockRelationshipTraversalCursor cursor = (BlockRelationshipTraversalCursor) traversalCursor;
        if (!cursor.initTo(currentNodeId, selection, neighbourNodeReference)) {
            // The reasoning here is that if the relationship selection from this node's POV is dense then we'll do
            // this "relationshipsTo" from the other end. This means initializing the relationship traversal cursor
            // for the other node, and therefore the selection gets reversed because we will look for relationships
            // from the other node's POV.
            cursor.init(
                    neighbourNodeReference,
                    selection.reverse(),
                    currentNodeId,
                    NULL,
                    /* we're the neighbour */
                    false);
        }
    }

    @Override
    public int[] relationshipTypes() {
        return relationshipCursor().relationshipTypes(entityReference());
    }

    @Override
    public void degrees(RelationshipSelection selection, Degrees.Mutator degrees) {
        relationshipCursor().degrees(entityReference(), selection, degrees);
    }

    private BlockRelationshipTraversalCursor relationshipCursor() {
        if (relationshipsCursor == null) {
            relationshipsCursor = new BlockRelationshipTraversalCursor(
                    stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker);
        }
        return relationshipsCursor;
    }

    @Override
    public boolean supportsFastDegreeLookup() {
        return true;
    }

    @Override
    public void check() {
        if (closed) {
            throw new IllegalStateException("Node cursor of type " + cursorType + "is already closed.");
        }
        if (x1Cursor == null) {
            throw new IllegalStateException("Node cursor of type " + cursorType
                    + " is not initialized property. CurrentNodeId: " + currentNodeId);
        }
    }

    @Override
    public void scan(boolean includeChangesFromThisTransaction) {
        reset();
        inScan = true;
        scanningRange = false;
        singleId = 0;
        highMark = x1Store.getHighId();
        this.includeChangesFromThisTransaction = includeChangesFromThisTransaction;
    }

    @Override
    public boolean scanBatch(AllNodeScan scan, long sizeHint) {
        reset();
        return ((BatchScanState) scan).scanBatch(sizeHint, this);
    }

    public boolean scanRange(long start, long stopExclusive) {
        if (highMark == NULL) {
            highMark = x1Store.getHighId();
        }
        if (start < 0 || start >= highMark) {
            reset();
            return false;
        }
        if (start >= stopExclusive) {
            reset();
            return true;
        }
        inScan = true;
        scanningRange = true;
        singleId = start;
        highMark = min(stopExclusive, highMark);
        return true;
    }

    @Override
    public void single(long reference) {
        singleId = reference;
        inScan = false;
    }

    @Override
    public boolean hasProperties() {
        return accessDataPage(HAS_PROPERTIES_ACCESSOR, false, stores, cursorContext, false);
    }

    @Override
    public Reference propertiesReference() {
        return entityReference() != NULL
                ? BlockReference.nodeReference(entityReference())
                : LongReference.NULL_REFERENCE;
    }

    @Override
    public void properties(StoragePropertyCursor propertyCursor, PropertySelection propertySelection) {
        if (propertySelection.isEmpty()) {
            propertyCursor.reset();
            return;
        }
        check();
        accessDataPage(PROPERTIES_ACCESSOR, Boolean.FALSE, propertyCursor, propertySelection, false);
    }

    @Override
    public long entityReference() {
        return currentNodeId;
    }

    @Override
    public boolean next() {
        if (inScan) {
            if (!scanningRange) {
                // When scanning everything check for new high id when we are at the end
                if (singleId >= highMark) {
                    highMark = x1Store.getHighId();
                }
            }
            while (singleId < highMark) {
                if (load(singleId++)) {
                    return true;
                }
            }
            inScan = false;
            singleId = NULL;
            highMark = NULL;
            currentNodeId = NULL;
        } else if (singleId >= 0) {
            long id = singleId;
            singleId = NULL;
            return load(id);
        }
        reset();
        return false;
    }

    boolean load(long singleId) {
        cursorAccessTracer.registerNode(singleId);
        ensureX1Cursor();
        if (!x1Store.node.positionCursor(x1Cursor, singleId)) {
            return false;
        }
        try {
            boolean inUse;
            x1Cursor.mark();
            do {
                x1Cursor.setOffsetToMark();
                byte header = readRecordHeader(x1Cursor);
                inUse = X1Record.inUse(header);
                x1HeaderAndLabelData = X1Record.hasXd(header)
                        ? x1Cursor.getLong(x1Cursor.getOffset() + X1Record.XD_ID_SIZE)
                        : x1Cursor.getLong();
            } while (x1Cursor.shouldRetry());
            x1Cursor.checkAndClearCursorException();
            currentNodeId = inUse ? singleId : NULL;
            return inUse;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void ensureX1Cursor() {
        if (x1Cursor == null || x1Cursor.includesChangesFromThisTransaction() != includeChangesFromThisTransaction) {
            x1Cursor = x1Store.readCursor(storeCursors, includeChangesFromThisTransaction);
            wrappedX1BlockByteBuffer.with(x1Cursor);
        }
    }

    private void ensureDynamicCursor() {
        if (dynamicCursor == null
                || dynamicCursor.includesChangesFromThisTransaction() != includeChangesFromThisTransaction) {
            dynamicCursor = dynamicStore.readCursor(storeCursors, includeChangesFromThisTransaction);
            wrappedDynamicBlockByteBuffer.with(dynamicCursor);
        }
    }

    @Override
    public void reset() {
        singleId = NULL;
        highMark = NULL;
        inScan = false;
        currentNodeId = NULL;
        includeChangesFromThisTransaction = true;
        if (relationshipsCursor != null) {
            // TODO try to reset less sometimes?
            relationshipsCursor.reset();
        }
    }

    @Override
    public void close() {
        closed = true;
        if (relationshipsCursor != null) {
            relationshipsCursor.close();
            relationshipsCursor = null;
        }
        x1Cursor = null;
        dynamicCursor = null;
    }

    private interface DataReader<T, X, X2> {
        T read(T result, long id, int labelsSize, int propertiesSize, ReadBuffer buffer, X extraData, X2 extraData2);

        default T readHugeProperties(T result, long id, X extraData, X2 extraData2) {
            return null;
        }

        default T readHugeLabels(T result, long id, Stores stores, CursorContext cursorContext, X extraData) {
            return null;
        }

        default boolean done(T result) {
            return result != null;
        }
    }

    static class BatchScanState implements AllNodeScan {
        private final AtomicLong nextStart = new AtomicLong(0);

        boolean scanBatch(long sizeHint, BlockNodeCursor nodeCursor) {
            long start = nextStart.getAndUpdate(operand -> overflowSafeAdd(operand, sizeHint));
            long stop = overflowSafeAdd(start, sizeHint);
            return nodeCursor.scanRange(start, stop);
        }

        private long overflowSafeAdd(long a, long b) {
            long result = a + b;
            return result >= 0 ? result : Long.MAX_VALUE;
        }
    }

    private record LabelsAndPropertiesMarker(int[] labels, boolean propertiesRead) {}

    private static short dataHeaderFromX1Data(long x1HeaderAndLabelData) {
        return (short) (x1HeaderAndLabelData & 0xFFFF);
    }

    public enum BlockCursorType {
        CURSOR_FACTORY,
        PROPERTY,
        IMPORT,
        SPD
    }

    private static long labelDataFromX1Data(long x1HeaderAndLabelData) {
        return x1HeaderAndLabelData >>> Short.SIZE;
    }
}
