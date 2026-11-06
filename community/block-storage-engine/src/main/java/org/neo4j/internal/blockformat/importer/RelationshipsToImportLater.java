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

import static org.neo4j.internal.blockformat.BlockConstants.NULL;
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
import static org.neo4j.internal.blockformat.importer.EntitiesToImportLater.Codec.NODE_MARKER_HEADER_FLAG;
import static org.neo4j.internal.blockformat.importer.EntitiesToImportLater.Codec.RECORD_TYPE_MASK;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.InputEntityVisitor;
import org.neo4j.internal.blockformat.GraphUpdates;
import org.neo4j.internal.blockformat.importer.RelationshipsIRWriter.RelationshipsIRWriterFactory;
import org.neo4j.internal.blockformat.importer.RelationshipsToImportLater.RelationshipCodec;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.memory.MemoryTracker;

/**
 * Intermediary store for relationships that are encountered during import and which should be imported later.
 * An import can split up relationship import on multiple ranges, based on node ID (see {@link NodeIdRange}
 * such that encountered relationships that are outside the current range can be deferred to be imported
 * later when importing for that range. Relationships are written at both start/end node sides and this
 * allows relationships to be imported for one side and then later be imported for the other side.
 * This intermediary format holds the generated relationship ID and its encoded properties so that both
 * sides get the exact same data.
 */
class RelationshipsToImportLater extends EntitiesToImportLater<RelationshipCodec>
        implements RelationshipsIRWriterFactory {

    RelationshipsToImportLater(
            FileSystemAbstraction fs,
            Path file,
            GraphUpdates.VersionCustomizations versionCustomizations,
            NodeIdRange nodeIdRange,
            int chunkSize,
            MemoryTracker memoryTracker)
            throws IOException {
        super(fs, file, versionCustomizations, nodeIdRange, chunkSize, memoryTracker);
    }

    @Override
    RelationshipCodec newCodec() {
        return new RelationshipCodec();
    }

    @Override
    public Writer newWriter() {
        return new Writer();
    }

    /**
     * The interaction point for writing relationships.
     */
    class Writer extends BaseWriter implements RelationshipsIRWriter {
        @Override
        public int writeInitial(
                ApplicationMode mode,
                long startNode,
                long endNode,
                int type,
                long relationshipId,
                Iterable<InputProperty> rawProperties)
                throws IOException {
            // Relationships are divided into ranges based on node ID, and in this case the relationship comes
            // from user input which means that this relationship should be noticed the first time
            // one of the nodes is within the imported range. So pick the lowest one, based on ID
            // this is the initial-pass phase
            return write(
                    mode,
                    Math.min(startNode, endNode),
                    startNode,
                    endNode,
                    type,
                    relationshipId,
                    encodeProperties(rawProperties),
                    false,
                    true);
        }

        @Override
        public int writeFinal(
                ApplicationMode mode,
                long startNode,
                long endNode,
                int type,
                long relationshipId,
                ByteBuffer properties,
                boolean propertiesOffloaded)
                throws IOException {
            // Relationships are divided into ranges based on node ID, and in this case the relationship comes
            // from a previous range which means that this relationships has had one side imported, and
            // we'll need to import it for the other side later, i.e. in a higher node ID range.
            // Therefor pick the higher one.
            // this is the final-pass phase
            return write(
                    mode,
                    Math.max(startNode, endNode),
                    startNode,
                    endNode,
                    type,
                    relationshipId,
                    properties,
                    propertiesOffloaded,
                    false);
        }

        private int write(
                ApplicationMode mode,
                long nodeIdDecidingRange,
                long startNode,
                long endNode,
                int type,
                long relationshipId,
                ByteBuffer properties,
                boolean propertiesOffloaded,
                boolean propertiesAreRaw)
                throws IOException {
            assert properties != null;
            int size = codec.prepareWrite(
                    mode, startNode, endNode, type, relationshipId, properties, propertiesOffloaded, propertiesAreRaw);
            return write(size, nodeIdDecidingRange);
        }
    }

    /**
     * format:
     * <pre>
     * HEADER 2B [XXss,PRro][mmpp,eett]
     * DATA      [startNode][type][endNode][relationshipId?][propertiesSize?][properties...]
     * o: properties offloaded
     * r: properties are in raw (original) format
     * R: has relationship ID (relationshipId != NULL)
     * P: has properties (propertiesSize > 0)
     * s: sizeCode for startNode
     * t: sizeCode for type
     * e: sizeCode for endNode
     * p: sizeCode for properties size
     * m: mode: CREATE: 10, UPDATE: 01, DELETE: 11
     * X: record type marker: 00 for a data record. Large entry pointer records are flagged with
     *    {@link Codec#LARGE_ENTRY_HEADER_FLAG} and consumed by {@link Chunk} before this codec's decode.
     */
    static class RelationshipCodec extends Codec {

        private static final int HEADER_SIZE = Byte.BYTES * 2;

        private static final byte MASK_PROPERTIES_OFFLOADED = 0b1;
        private static final byte MASK_PROPERTIES_ARE_RAW = 0b10;
        private static final byte MASK_HAS_RELATIONSHIP = 0b100;
        private static final byte MASK_HAS_PROPERTIES = 0b1000;
        private static final int SHIFT_MODE = 6;

        private ApplicationMode mode;
        private long startNode;
        private long endNode;
        private int type;
        private long relationshipId;
        private ByteBuffer properties;
        private boolean propertiesOffloaded;
        private boolean propertiesAreRaw;
        private int propertiesSize;
        private byte startNodeSizeCode;
        private byte typeSizeCode;
        private byte endNodeSizeCode;
        private byte propertiesSizeSizeCode;

        int prepareWrite(
                ApplicationMode mode,
                long startNode,
                long endNode,
                int type,
                long relationshipId,
                ByteBuffer properties,
                boolean propertiesOffloaded,
                boolean propertiesAreRaw) {
            this.mode = mode;
            this.startNode = startNode;
            this.endNode = endNode;
            this.type = type;
            this.relationshipId = relationshipId;
            this.properties = properties;
            this.propertiesOffloaded = propertiesOffloaded;
            this.propertiesAreRaw = propertiesAreRaw;

            propertiesSize = properties.remaining();
            startNodeSizeCode = longValueSizeCode(startNode);
            typeSizeCode = intValueSizeCode(type);
            endNodeSizeCode = longValueSizeCode(endNode);
            propertiesSizeSizeCode = intValueSizeCode(propertiesSize);
            boolean hasRelationshipId = relationshipId != NULL;
            boolean hasProperties = propertiesSize > 0;
            return Short.BYTES
                    + sizeOfLongSizeIndex(startNodeSizeCode)
                    + sizeOfIntSizeIndex(typeSizeCode)
                    + sizeOfLongSizeIndex(endNodeSizeCode)
                    + (hasRelationshipId ? Long.BYTES : 0)
                    + (hasProperties ? sizeOfIntSizeIndex(propertiesSizeSizeCode) : 0)
                    + propertiesSize;
        }

        void encode(ByteBuffer buffer) {
            boolean hasRelationshipId = relationshipId != NULL;
            boolean hasProperties = propertiesSize > 0;

            byte header1 = 0;
            header1 |= propertiesOffloaded ? MASK_PROPERTIES_OFFLOADED : 0;
            header1 |= propertiesAreRaw ? MASK_PROPERTIES_ARE_RAW : 0;
            header1 |= hasRelationshipId ? MASK_HAS_RELATIONSHIP : 0;
            header1 |= hasProperties ? MASK_HAS_PROPERTIES : 0;
            header1 |= (byte) (startNodeSizeCode << 4);
            buffer.put(header1);

            byte header2 = 0;
            header2 |= typeSizeCode;
            header2 |= (byte) (endNodeSizeCode << 2);
            header2 |= (byte) (propertiesSizeSizeCode << 4);
            header2 |= (byte) (encodeApplicationMode(mode) << SHIFT_MODE);
            buffer.put(header2);
            encodeLongValue(startNode, startNodeSizeCode, buffer);
            encodeIntValue(type, typeSizeCode, buffer);
            encodeLongValue(endNode, endNodeSizeCode, buffer);
            if (hasRelationshipId) {
                buffer.putLong(relationshipId);
            }
            if (hasProperties) {
                encodeIntValue(propertiesSize, propertiesSizeSizeCode, buffer);
            }
            buffer.put(properties);
        }

        boolean fullEntityAvailable(ByteBuffer buffer) {
            // must be able to get at least one byte to check the type of record
            if (!buffer.hasRemaining()) {
                return false;
            }

            int remaining = buffer.remaining();
            if ((buffer.get(buffer.position()) & Codec.LARGE_ENTRY_HEADER_FLAG) != 0) {
                return remaining >= LargeEntriesChannel.RECORD_SIZE;
            }

            if (remaining < HEADER_SIZE) {
                // must be able to read the headers at least
                return false;
            }

            int position = buffer.position();
            byte header1 = buffer.get(position);
            byte header2 = buffer.get(position + 1);

            byte startNodeSizeCode = (byte) ((header1 >> 4) & 0x3);
            byte typeSizeCode = (byte) (header2 & 0x3);
            byte endNodeSizeCode = (byte) ((header2 >> 2) & 0x3);
            byte propertiesSizeSizeCode = (byte) ((header2 >> 4) & 0x3);
            boolean hasRelationshipId = (header1 & MASK_HAS_RELATIONSHIP) != 0;
            boolean hasProperties = (header1 & MASK_HAS_PROPERTIES) != 0;

            int sizeRequired = HEADER_SIZE;
            sizeRequired += sizeOfLongSizeIndex(startNodeSizeCode);
            sizeRequired += sizeOfIntSizeIndex(typeSizeCode);
            sizeRequired += sizeOfLongSizeIndex(endNodeSizeCode);
            sizeRequired += hasRelationshipId ? Long.BYTES : 0;
            int propertiesSizeByteLength = sizeOfIntSizeIndex(propertiesSizeSizeCode);
            if (hasProperties && sizeRequired + propertiesSizeByteLength >= remaining) {
                // as we have properties, there must be at least 1 byte to read for the actual size required
                return false;
            }
            sizeRequired += hasProperties
                    ? propertiesSizeByteLength
                            + decodeIntValue(propertiesSizeSizeCode, buffer, buffer.position() + sizeRequired)
                    : 0;
            return sizeRequired <= remaining;
        }

        @Override
        void encode(ByteBuffer buffer, int offset) {
            boolean hasRelationshipId = relationshipId != NULL;
            boolean hasProperties = propertiesSize > 0;

            byte header1 = 0;
            header1 |= propertiesOffloaded ? MASK_PROPERTIES_OFFLOADED : 0;
            header1 |= propertiesAreRaw ? MASK_PROPERTIES_ARE_RAW : 0;
            header1 |= hasRelationshipId ? MASK_HAS_RELATIONSHIP : 0;
            header1 |= hasProperties ? MASK_HAS_PROPERTIES : 0;
            header1 |= (byte) (startNodeSizeCode << 4);
            buffer.put(offset++, header1);

            byte header2 = 0;
            header2 |= typeSizeCode;
            header2 |= (byte) (endNodeSizeCode << 2);
            header2 |= (byte) (propertiesSizeSizeCode << 4);
            header2 |= (byte) (encodeApplicationMode(mode) << SHIFT_MODE);
            buffer.put(offset++, header2);
            encodeLongValue(startNode, startNodeSizeCode, buffer, offset);
            offset += sizeOfLongSizeIndex(startNodeSizeCode);
            encodeIntValue(type, typeSizeCode, buffer, offset);
            offset += sizeOfIntSizeIndex(typeSizeCode);
            encodeLongValue(endNode, endNodeSizeCode, buffer, offset);
            offset += sizeOfLongSizeIndex(endNodeSizeCode);
            if (hasRelationshipId) {
                buffer.putLong(offset, relationshipId);
                offset += Long.BYTES;
            }
            if (hasProperties) {
                encodeIntValue(propertiesSize, propertiesSizeSizeCode, buffer, offset);
                offset += sizeOfIntSizeIndex(propertiesSizeSizeCode);
            }
            buffer.put(offset, properties, 0, propertiesSize);
        }

        @Override
        void decode(ByteBuffer buffer, InputEntityVisitor visitor) throws IOException {
            byte header1 = buffer.get();
            byte header2 = buffer.get();
            byte startNodeSizeCode = (byte) ((header1 >> 4) & 0x3);
            byte typeSizeCode = (byte) (header2 & 0x3);
            byte endNodeSizeCode = (byte) ((header2 >> 2) & 0x3);
            byte propertiesSizeSizeCode = (byte) ((header2 >> 4) & 0x3);
            boolean hasRelationshipId = (header1 & MASK_HAS_RELATIONSHIP) != 0;
            boolean hasProperties = (header1 & MASK_HAS_PROPERTIES) != 0;
            ApplicationMode mode =
                    decodeApplicationMode((byte) ((header2 >>> SHIFT_MODE) & ApplicationModeEncoding.MASK));

            long startNodeId = decodeLongValue(startNodeSizeCode, buffer);
            int type = decodeIntValue(typeSizeCode, buffer);
            long endNodeId = decodeLongValue(endNodeSizeCode, buffer);
            visitor.applicationMode(mode);
            visitor.startId(startNodeId);
            visitor.type(type);
            visitor.endId(endNodeId);
            if (hasRelationshipId) {
                var relationshipId = buffer.getLong();
                visitor.id(relationshipId);
            }
            int propertiesSize = hasProperties ? decodeIntValue(propertiesSizeSizeCode, buffer) : 0;
            var properties = buffer.slice(buffer.position(), propertiesSize);
            if ((header1 & MASK_PROPERTIES_ARE_RAW) != 0) {
                decodeRawProperties(properties, visitor);
            } else {
                boolean propertiesOffloaded = (header1 & MASK_PROPERTIES_OFFLOADED) != 0;
                visitor.properties(properties, propertiesOffloaded);
            }
            buffer.position(buffer.position() + propertiesSize);
            visitor.endOfEntity();
        }
    }

    /**
     * format:
     * <pre>
     * HEADER 1B [01xx,xxxx] (record-type bits 01; x bits unused, available for future use)
     * DATA      [fileId][byteOffsetOfFileChunk][separatorsToSkip][lineNumber]
     * </pre>
     */
    public record NodeMarker(int fileId, long byteOffsetOfFileChunk, int separatorsToSkip, long lineNumber) {

        void write(DataOutput dataOutput) throws IOException {
            dataOutput.writeByte(NODE_MARKER_HEADER_FLAG);
            dataOutput.writeInt(fileId);
            dataOutput.writeLong(byteOffsetOfFileChunk);
            dataOutput.writeInt(separatorsToSkip);
            dataOutput.writeLong(lineNumber);
        }

        /**
         * Reads a NodeMarker from the given DataInput, or returns null if the header byte does not match
         * NODE_MARKER_HEADER_FLAG, indicating that the data does not represent a NodeMarker.
         *
         * @throws java.io.EOFException if the end of the input is reached before reading a complete NodeMarker
         */
        static NodeMarker read(DataInput dataInput) throws IOException {
            byte header = dataInput.readByte();
            if ((header & RECORD_TYPE_MASK) != NODE_MARKER_HEADER_FLAG) {
                return null;
            }
            int fileId = dataInput.readInt();
            long byteOffsetOfFileChunk = dataInput.readLong();
            int separatorsToSkip = dataInput.readInt();
            long lineNumber = dataInput.readLong();
            return new NodeMarker(fileId, byteOffsetOfFileChunk, separatorsToSkip, lineNumber);
        }
    }
}
