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
package org.neo4j.internal.blockformat.importer;

import static org.neo4j.internal.blockformat.VByte.decodeIntValue;
import static org.neo4j.internal.blockformat.VByte.decodeLongValue;
import static org.neo4j.internal.blockformat.VByte.encodeIntValue;
import static org.neo4j.internal.blockformat.VByte.encodeLongValue;
import static org.neo4j.internal.blockformat.VByte.intValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.longValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.sizeOfIntSizeIndex;
import static org.neo4j.internal.blockformat.VByte.sizeOfLongSizeIndex;
import static org.neo4j.internal.blockformat.importer.ApplicationModeEncoding.decodeApplicationMode;
import static org.neo4j.internal.blockformat.importer.ApplicationModeEncoding.encodeApplicationMode;
import static org.neo4j.io.ByteUnit.mebiBytes;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.function.BiConsumer;
import org.apache.commons.lang3.mutable.MutableObject;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.InputEntityVisitor;
import org.neo4j.batchimport.api.input.ReadableGroups;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BufferFullException;
import org.neo4j.internal.blockformat.GraphUpdates;
import org.neo4j.internal.blockformat.LabelsFormat;
import org.neo4j.internal.blockformat.importer.NodesToImportLater.NodeCodec;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

class NodesToImportLater extends EntitiesToImportLater<NodeCodec> {
    private final ReadableGroups groups;

    NodesToImportLater(
            FileSystemAbstraction fs,
            Path file,
            GraphUpdates.VersionCustomizations versionCustomizations,
            NodeIdRange nodeIdRange,
            ReadableGroups groups,
            int chunkSize,
            MemoryTracker memoryTracker)
            throws IOException {
        super(fs, file, versionCustomizations, nodeIdRange, chunkSize, memoryTracker);
        this.groups = groups;
    }

    @Override
    NodeCodec newCodec() {
        return new NodeCodec(groups);
    }

    Writer newWriter() {
        return new Writer();
    }

    class Writer extends BaseWriter {
        int write(
                ApplicationMode mode,
                Object inputId,
                Group inputIdGroup,
                long nodeId,
                Iterable<InputProperty> rawProperties,
                IntSet addedLabels,
                IntSet removedLabels)
                throws IOException {
            assert rawProperties != null;
            assert (inputId != null) == (inputIdGroup != null)
                    : "Either both or none of inputId and inputIdGroup should be provided";

            var encodedProperties = encodeProperties(rawProperties);
            var encodedInputId =
                    inputId != null ? encodeSingleValue(inputId instanceof Value val ? val : Values.of(inputId)) : null;
            int size = codec.prepareWrite(
                    mode, encodedInputId, inputIdGroup, nodeId, encodedProperties, addedLabels, removedLabels);
            return write(size, nodeId);
        }
    }

    /**
     * format:
     * <pre>
     * HEADER 1B [00__,_Ioo]
     * HEADER 2B [ggOR,APmm][rraa,ppii]
     * DATA      [nodeId?][propertiesSize?][properties...][added labels...][removed labels...][objectId][groupId]
     * i: sizeCode for nodeId
     * p: sizeCode for properties size
     * a: sizeCode for number of added labels
     * r: sizeCode for number of removed labels
     * m: mode: CREATE: 10, UPDATE: 01, DELETE: 11
     * P: has properties
     * A: has added labels
     * R: has removed labels
     * O: has inputId
     * g: sizeCode for groupId
     * o: sizeCode for inputId
     * I: has node ID
     * </pre>
     */
    static class NodeCodec extends Codec {
        private static final int HAS_PROPERTIES_MASK = 0b100_00000000;
        private static final int HAS_ADDED_LABELS_MASK = 0b1000_00000000;
        private static final int HAS_REMOVED_LABELS_MASK = 0b10000_00000000;
        private static final int HAS_INPUT_ID_MASK = 0b100000_00000000;
        private static final int HAS_NODE_ID_MASK = 0b100;

        private final ReadableGroups groups;
        private ApplicationMode mode;
        private Group inputIdGroup;
        private long nodeId;
        private ByteBuffer properties;
        private ByteBuffer encodedInputId;

        private byte nodeIdSizeCode;
        private int propertiesSize;
        private byte propertiesSizeSizeCode;
        private final MutableObject<BlockByteBuffer> addedLabelsBuffer =
                new MutableObject<>(BlockByteBuffer.wrap(new byte[512]));
        private final MutableObject<BlockByteBuffer> removedLabelsBuffer =
                new MutableObject<>(BlockByteBuffer.wrap(new byte[512]));
        private byte addedLabelsSizeCode;
        private byte removedLabelsSizeCode;
        private boolean hasAddedLabels;
        private boolean hasRemovedLabels;
        private int inputIdSize;
        private byte inputIdSizeSizeCode;
        private byte inputIdGroupSizeCode;

        NodeCodec(ReadableGroups groups) {
            this.groups = groups;
        }

        @Override
        void encode(ByteBuffer buffer, int offset) {
            boolean hasProperties = propertiesSize > 0;
            boolean hasNodeId = nodeId != BlockConstants.NULL;

            byte header1 = 0;
            header1 |= inputIdSizeSizeCode;
            header1 |= hasNodeId ? HAS_NODE_ID_MASK : 0;
            buffer.put(offset++, header1);

            short header2 = 0;
            header2 |= nodeIdSizeCode;
            header2 |= propertiesSizeSizeCode << 2;
            header2 |= addedLabelsSizeCode << 4;
            header2 |= removedLabelsSizeCode << 6;
            header2 |= encodeApplicationMode(mode) << 8;
            header2 |= hasProperties ? HAS_PROPERTIES_MASK : 0;
            header2 |= hasAddedLabels ? HAS_ADDED_LABELS_MASK : 0;
            header2 |= hasRemovedLabels ? HAS_REMOVED_LABELS_MASK : 0;
            header2 |= inputIdSize > 0 ? HAS_INPUT_ID_MASK : 0;
            header2 |= inputIdGroupSizeCode << 14;
            buffer.putShort(offset, header2);
            offset += Short.BYTES;

            if (hasNodeId) {
                encodeLongValue(nodeId, nodeIdSizeCode, buffer, offset);
                offset += sizeOfLongSizeIndex(nodeIdSizeCode);
            }
            if (hasProperties) {
                offset = putBuffer(propertiesSize, propertiesSizeSizeCode, buffer, offset, properties);
            }
            offset = putLabels(buffer, offset, hasAddedLabels, addedLabelsBuffer.get(), addedLabelsSizeCode);
            offset = putLabels(buffer, offset, hasRemovedLabels, removedLabelsBuffer.get(), removedLabelsSizeCode);
            if (encodedInputId != null) {
                offset = putBuffer(inputIdSize, inputIdSizeSizeCode, buffer, offset, encodedInputId);
                encodeIntValue(inputIdGroup.id(), inputIdGroupSizeCode, buffer, offset);
            }
        }

        @Override
        void decode(ByteBuffer buffer, InputEntityVisitor visitor) throws IOException {
            byte header1 = buffer.get();
            short header2 = buffer.getShort();
            byte nodeIdSizeCode = (byte) (header2 & 0x3);
            byte propertiesSizeSizeCode = (byte) ((header2 >> 2) & 0x3);
            byte addedLabelsSizeCode = (byte) ((header2 >> 4) & 0x3);
            byte removedLabelsSizeCode = (byte) ((header2 >> 6) & 0x3);
            boolean hasProperties = (header2 & HAS_PROPERTIES_MASK) != 0;
            boolean hasAddedLabels = (header2 & HAS_ADDED_LABELS_MASK) != 0;
            boolean hasRemovedLabels = (header2 & HAS_REMOVED_LABELS_MASK) != 0;
            boolean hasInputId = (header2 & HAS_INPUT_ID_MASK) != 0;
            ApplicationMode mode = decodeApplicationMode((byte) ((header2 >>> 8) & ApplicationModeEncoding.MASK));
            byte inputIdGroupSizeCode = (byte) ((header2 >> 14) & 0x3);
            byte inputIdSizeSizeCode = (byte) (header1 & 0x3);
            boolean hasNodeId = (header1 & HAS_NODE_ID_MASK) != 0;

            long nodeId = hasNodeId ? decodeLongValue(nodeIdSizeCode, buffer) : BlockConstants.NULL;
            visitor.applicationMode(mode);
            if (hasNodeId) {
                visitor.id(nodeId);
            }

            if (hasProperties) {
                int propertiesSize = decodeIntValue(propertiesSizeSizeCode, buffer);
                var properties = buffer.slice(buffer.position(), propertiesSize);
                decodeRawProperties(properties, visitor);
                buffer.position(buffer.position() + propertiesSize);
            }

            decodeLabels(buffer, visitor, hasAddedLabels, addedLabelsSizeCode, (lbls, v) -> v.labels(lbls));
            decodeLabels(buffer, visitor, hasRemovedLabels, removedLabelsSizeCode, (lbls, v) -> v.removedLabels(lbls));
            if (hasInputId) {
                var inputIdSize = decodeIntValue(inputIdSizeSizeCode, buffer);
                int pos = buffer.position();
                var inputId = decodeValue(buffer).asObjectCopy();
                buffer.position(pos + inputIdSize);
                int inputGroupId = decodeIntValue(inputIdGroupSizeCode, buffer);
                var group = groups.get(inputGroupId);
                visitor.id(inputId, group);
            }
            visitor.endOfEntity();
        }

        private int putBuffer(int size, byte sizeSizeCode, ByteBuffer target, int offset, ByteBuffer data) {
            encodeIntValue(size, sizeSizeCode, target, offset);
            offset += sizeOfIntSizeIndex(sizeSizeCode);
            target.put(offset, data, 0, size);
            offset += size;
            return offset;
        }

        private static void decodeLabels(
                ByteBuffer buffer,
                InputEntityVisitor visitor,
                boolean hasLabels,
                byte labelsSizeCode,
                BiConsumer<int[], InputEntityVisitor> consumer) {
            if (hasLabels) {
                var labelsReader = new LabelsFormat.Reader();
                int dataSize = decodeIntValue(labelsSizeCode, buffer);
                byte[] labelsData = new byte[dataSize];
                buffer.get(labelsData);
                int[] labels = labelsReader.labels(BlockByteBuffer.wrap(labelsData), dataSize);
                consumer.accept(labels, visitor);
            }
        }

        public int prepareWrite(
                ApplicationMode mode,
                ByteBuffer encodedInputId,
                Group inputIdGroup,
                long nodeId,
                ByteBuffer properties,
                IntSet addedLabels,
                IntSet removedLabels) {
            this.mode = mode;
            this.inputIdGroup = inputIdGroup;
            this.nodeId = nodeId;
            this.properties = properties;
            this.encodedInputId = encodedInputId;

            boolean hasNodeId = nodeId != BlockConstants.NULL;
            nodeIdSizeCode = hasNodeId ? longValueSizeCode(nodeId) : 0;
            propertiesSize = properties.remaining();
            propertiesSizeSizeCode = intValueSizeCode(propertiesSize);
            inputIdSize = encodedInputId != null ? encodedInputId.limit() : 0;
            inputIdSizeSizeCode = intValueSizeCode(inputIdSize);
            inputIdGroupSizeCode = inputIdGroup != null ? intValueSizeCode(inputIdGroup.id()) : 0;

            hasAddedLabels = encodeLabels(addedLabels, addedLabelsBuffer);
            hasRemovedLabels = encodeLabels(removedLabels, removedLabelsBuffer);
            int addedLabelsSize = hasAddedLabels ? addedLabelsBuffer.get().limit() : 0;
            addedLabelsSizeCode = intValueSizeCode(addedLabelsSize);
            int removedLabelsSize = hasRemovedLabels ? removedLabelsBuffer.get().limit() : 0;
            removedLabelsSizeCode = intValueSizeCode(removedLabelsSize);

            return Short.BYTES
                    + Byte.BYTES
                    + (hasNodeId ? sizeOfLongSizeIndex(nodeIdSizeCode) : 0)
                    + (propertiesSize > 0 ? sizeOfIntSizeIndex(propertiesSizeSizeCode) : 0)
                    + propertiesSize
                    + (inputIdSize > 0 ? sizeOfIntSizeIndex(inputIdSizeSizeCode) : 0)
                    + inputIdSize
                    + (inputIdSize > 0 ? sizeOfIntSizeIndex(inputIdGroupSizeCode) : 0)
                    + (hasAddedLabels ? sizeOfIntSizeIndex(addedLabelsSizeCode) : 0)
                    + addedLabelsSize
                    + (hasRemovedLabels ? sizeOfIntSizeIndex(removedLabelsSizeCode) : 0)
                    + removedLabelsSize;
        }

        private boolean encodeLabels(IntSet labels, MutableObject<BlockByteBuffer> target) {
            if (labels.isEmpty()) {
                return false;
            }

            while (true) {
                var buffer = target.get();
                try {
                    LabelsFormat.write(labels.toSortedArray(), buffer.clear());
                    buffer.flip();
                    break;
                } catch (BufferFullException e) {
                    // Grow the buffer
                    int currentCapacity = buffer.capacity();
                    if (currentCapacity >= mebiBytes(1)) {
                        throw e;
                    }
                    target.setValue(BlockByteBuffer.wrap(new byte[currentCapacity * 2]));
                }
            }
            return true;
        }

        private int putLabels(
                ByteBuffer buffer, int offset, boolean hasLabels, BlockByteBuffer labels, byte lengthSizeCode) {
            if (hasLabels) {
                int size = labels.limit();
                offset = putBuffer(size, lengthSizeCode, buffer, offset, labels.raw());
            }
            return offset;
        }
    }
}
