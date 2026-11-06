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

import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.neo4j.internal.blockformat.BlockByteBuffer.wrapAndRetainByteOrder;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.VByte.decodeIntValue;
import static org.neo4j.internal.blockformat.VByte.decodeLongValue;
import static org.neo4j.internal.blockformat.VByte.encodeIntValue;
import static org.neo4j.internal.blockformat.VByte.encodeLongValue;
import static org.neo4j.internal.blockformat.VByte.intValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.longValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.sizeOfIntSizeIndex;
import static org.neo4j.internal.blockformat.VByte.sizeOfLongSizeIndex;
import static org.neo4j.io.ByteUnit.bytesToString;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.EnumMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.collections.api.factory.Lists;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.RelationshipsIRPhase;
import org.neo4j.batchimport.api.input.RelationshipsIrRangeData;
import org.neo4j.batchimport.api.input.ResumableState;
import org.neo4j.batchimport.api.input.ResumableStateData;
import org.neo4j.batchimport.api.input.ResumableStateData.ResumableStateDataBuilder;
import org.neo4j.function.ThrowingAction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.blockformat.VByte;
import org.neo4j.internal.blockformat.importer.EntitiesToImportLater.InputProperty;
import org.neo4j.internal.blockformat.importer.ImportFilesDataManager.RangedFileType;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.internal.blockformat.importer.RelationshipsIRWriter.RelationshipsIRAndPropertiesWriterFactory;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.memory.ByteBuffers;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageProperty;

class RelationshipsIR implements RelationshipsIRAndPropertiesWriterFactory, AutoCloseable, ResumableState {

    private static final List<RelationshipsIRPhase> ALL_VALUES = List.of(RelationshipsIRPhase.values());

    private final VersionCustomizations versionCustomizations;
    private final NodeIdRange nodeIdRange;
    private final int irWorkerReaderBufferSize;
    private final int irWorkerWriterBufferSize;
    private final MemoryTracker memoryTracker;

    private final Range[] ranges;

    RelationshipsIR(
            ImportFilesDataManager filesDataManager,
            VersionCustomizations versionCustomizations,
            NodeIdRange nodeIdRange,
            int irWorkerReaderBufferSize,
            int irWorkerWriterBufferSize,
            MemoryTracker memoryTracker)
            throws IOException {
        this.versionCustomizations = versionCustomizations;
        this.nodeIdRange = nodeIdRange;
        this.irWorkerReaderBufferSize = irWorkerReaderBufferSize;
        this.irWorkerWriterBufferSize = irWorkerWriterBufferSize;
        this.memoryTracker = memoryTracker;
        this.ranges = initRanges(filesDataManager, nodeIdRange);
    }

    void read(int rangeIndex, RelationshipsHandler visitor) throws IOException {
        var range = ranges[rangeIndex];
        int bufferSize = irWorkerReaderBufferSize;
        var buffer = ByteBuffers.allocateDirect(bufferSize, LITTLE_ENDIAN, memoryTracker);
        try {
            for (var phase : ALL_VALUES) {
                boolean hasRelationships = range.hasRelationshipsInPhase.get(phase);
                visitor.onStart(phase, hasRelationships);

                if (hasRelationships) {
                    try (var channel = range.openReadChannel(phase)) {
                        while (channel.read(buffer) != -1) {
                            if (RelationshipCodec.decode(buffer.flip(), visitor)) {
                                buffer.compact();
                                continue;
                            }

                            // need to increase the buffer size as no records were read
                            bufferSize *= 2;
                            if (bufferSize > (irWorkerReaderBufferSize * 16)) {
                                throw new IOException(
                                        "Error reading the relationships IR - the buffer grew too much when trying to read one record. Expected the record to fit in %s but buffer grew to %s"
                                                .formatted(
                                                        bytesToString(irWorkerReaderBufferSize),
                                                        bytesToString(bufferSize)));
                            }

                            var oldBuffer = buffer;
                            buffer = ByteBuffers.allocateDirect(bufferSize, LITTLE_ENDIAN, memoryTracker);
                            buffer.put(oldBuffer);
                            ByteBuffers.releaseBuffer(oldBuffer, memoryTracker);
                        }

                        if (buffer.position() > 0) {
                            throw new IOException("Range " + rangeIndex + " expected to read " + buffer.position()
                                    + " more bytes before the data ran out. The relationship IR for this range is"
                                    + " missing or incomplete.");
                        }
                    }
                }

                visitor.onEnd(phase);
            }
        } finally {
            ByteBuffers.releaseBuffer(buffer, memoryTracker);
        }
    }

    void onAllInitialPhasesComplete() throws IOException {
        for (int rangeIndex = 0; rangeIndex < nodeIdRange.numRanges(); rangeIndex++) {
            ranges[rangeIndex].onInitialPhaseComplete();
        }
    }

    void onFinalPhaseComplete(int rangeIx) throws IOException {
        ranges[rangeIx].onFinalPhaseComplete();
    }

    public long sizeOfRangeData(int rangeIx) throws IOException {
        return ranges[rangeIx].size();
    }

    public PagedFile pageForDenseRelationships(PageCache pageCache, int rangeIx) throws IOException {
        return ranges[rangeIx].pageForDenseRelationships(pageCache);
    }

    public Path pathForDenseRelationships(int rangeIx) {
        return ranges[rangeIx].pathForDenseRelationships();
    }

    public void clearInitialAndFinalIRs(int rangeIx) throws IOException {
        ranges[rangeIx].clearInitialAndFinalIRs();
    }

    public void clearProperties(int rangeIx) throws IOException {
        ranges[rangeIx].clearProperties();
    }

    public void clearGroupedIR(int rangeIx) throws IOException {
        ranges[rangeIx].clearGroupedIR();
    }

    public void rangeCompleted(int rangeIx) throws IOException {
        ranges[rangeIx].close();
    }

    @Override
    public StoreChannel openPropertiesChannel(int rangeIx) throws IOException {
        return ranges[rangeIx].openPropertiesChannel();
    }

    @Override
    public int numberOfRanges() {
        return ranges.length;
    }

    @Override
    public NodeIdRange.Range range(int rangeIx) {
        return nodeIdRange.range(rangeIx);
    }

    @Override
    public RelationshipsIRWriter newWriter() {
        return new Writer();
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(ranges);
    }

    private Range rangeById(long id) {
        return ranges[nodeIdRange.rangeForNodeId(id)];
    }

    @Override
    public void checkpoint(ResumableStateDataBuilder resumableStateDataBuilder) throws IOException {
        for (Range range : ranges) {
            range.checkpoint(resumableStateDataBuilder);
        }
    }

    @Override
    public void resumeFromCheckpoint(ResumableStateData resumableStateData) throws IOException {
        for (Range range : ranges) {
            range.resumeFromCheckpoint(resumableStateData);
        }
    }

    @Override
    public void resumeFromStart() {
        for (Range range : ranges) {
            range.resumeFromStart();
        }
    }

    interface RelationshipsHandler {

        int resolveRelationshipType(String type);

        int resolveProperty(String type);

        void onStart(RelationshipsIRPhase phase, boolean hasRelationships) throws IOException;

        void onRelationship(long start, int type, long end, List<StorageProperty> properties) throws IOException;

        void onRelationship(long id, long start, int type, long end, EncodedProperties properties) throws IOException;

        void onEnd(RelationshipsIRPhase phase) throws IOException;
    }

    private static Range[] initRanges(ImportFilesDataManager filesDataManager, NodeIdRange nodeIdRange)
            throws IOException {
        int numRanges = nodeIdRange.numRanges();
        var ranges = new Range[numRanges];
        for (int rangeIndex = 0; rangeIndex < numRanges; rangeIndex++) {
            ranges[rangeIndex] =
                    new Range(filesDataManager.fileSystem(), IRPaths.create(filesDataManager, rangeIndex), rangeIndex);
        }
        return ranges;
    }

    /**
     * Represents relationships that fall in a certain range of node IDs.
     * Basically a {@link StoreChannel} and some means of buffering written relationship data and flushing on full.
     */
    private static final class Range implements Closeable, ResumableState {

        private final EnumMap<RelationshipsIRPhase, Boolean> hasRelationshipsInPhase =
                new EnumMap<>(RelationshipsIRPhase.class);
        private boolean initialPassDone = false;
        private final AtomicLong nextIRPosition = new AtomicLong();

        private final IRPaths paths;
        private final FileSystemAbstraction fs;

        private final int rangeIndex;

        private StoreChannel writeChannel;

        private volatile boolean hasRelationships = false;

        private Range(FileSystemAbstraction fs, IRPaths paths, int rangeIndex) throws IOException {
            this.fs = fs;
            this.rangeIndex = rangeIndex;
            this.writeChannel = fs.write(paths.initialPassIR);
            this.paths = paths;

            hasRelationshipsInPhase.put(RelationshipsIRPhase.INITIAL_PASS, false);
            hasRelationshipsInPhase.put(RelationshipsIRPhase.FINAL_PASS, false);
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(writeChannel);
        }

        private int onRelationship() {
            hasRelationships = true;
            return rangeIndex;
        }

        private void writeIR(ByteBuffer buffer) throws IOException {
            long position = nextIRPosition.getAndAdd(buffer.limit());
            writeChannel.writeAll(buffer, position);
        }

        private Path pathForDenseRelationships() {
            return paths.denseIR;
        }

        private void clearInitialAndFinalIRs() throws IOException {
            writeChannel.close();
            writeChannel = null;
            fs.deleteFile(paths.initialPassIR);
            fs.deleteFile(paths.finalPassIR);
        }

        private void clearProperties() throws IOException {
            fs.deleteFile(paths.properties);
        }

        private void clearGroupedIR() throws IOException {
            fs.deleteFile(paths.denseIR);
        }

        private PagedFile pageForDenseRelationships(PageCache pageCache) throws IOException {
            // create the file before mapping
            fs.write(paths.denseIR);
            var pagedFile = pageCache.map(new StoreFile(paths.denseIR), "DenseIR" + rangeIndex);
            pagedFile.setDeleteOnClose(true);
            return pagedFile;
        }

        private long size() throws IOException {
            long size = fs.fileExists(paths.initialPassIR) ? fs.getFileSize(paths.initialPassIR) : 0;
            size += fs.fileExists(paths.finalPassIR) ? fs.getFileSize(paths.finalPassIR) : 0;
            return size;
        }

        private StoreChannel openPropertiesChannel() throws IOException {
            return fs.write(paths.properties);
        }

        private void onInitialPhaseComplete() throws IOException {
            onPhaseComplete(RelationshipsIRPhase.INITIAL_PASS, this::switchToFinalPassChannel);
        }

        private void onFinalPhaseComplete() throws IOException {
            onPhaseComplete(RelationshipsIRPhase.FINAL_PASS, null);
        }

        private void onPhaseComplete(RelationshipsIRPhase phase, ThrowingAction<IOException> action)
                throws IOException {
            flush();
            hasRelationshipsInPhase.put(phase, hasRelationships);
            hasRelationships = false;
            if (action != null) {
                action.apply();
            }
        }

        private StoreChannel openReadChannel(RelationshipsIRPhase phase) throws IOException {
            return fs.read(phase == RelationshipsIRPhase.INITIAL_PASS ? paths.initialPassIR : paths.finalPassIR);
        }

        private void flush() throws IOException {
            writeChannel.flush();
        }

        private void switchToFinalPassChannel() throws IOException {
            writeChannel.close();
            writeChannel = fs.write(paths.finalPassIR);
            initialPassDone = true;
            nextIRPosition.set(0);
        }

        @Override
        public void checkpoint(ResumableStateDataBuilder checkpointDataBuilder) throws IOException {
            checkpointDataBuilder.addRelationshipsIrRange(new RelationshipsIrRangeData(
                    hasRelationshipsInPhase, initialPassDone, nextIRPosition.get(), hasRelationships));
            flush();
        }

        @Override
        public void resumeFromCheckpoint(ResumableStateData checkpointData) throws IOException {
            RelationshipsIrRangeData rangeData =
                    checkpointData.relationshipsIrRanges().get(rangeIndex);

            hasRelationshipsInPhase.putAll(rangeData.hasRelationshipsInPhase());

            if (rangeData.initialPassDone()) {
                switchToFinalPassChannel();
            }
            nextIRPosition.set(rangeData.nextIrPosition());
            writeChannel.truncate(rangeData.nextIrPosition());
            hasRelationships = rangeData.hasRelationships();
        }

        @Override
        public void resumeFromStart() {
            // Nothing to do
        }
    }

    private class Writer implements RelationshipsIRWriter {

        private final RelationshipCodec codec = new RelationshipCodec(versionCustomizations);

        private final ByteBuffer[] rangeBuffers = new ByteBuffer[nodeIdRange.numRanges()];

        @Override
        public int writeInitial(
                ApplicationMode mode,
                long startNode,
                long endNode,
                int type,
                long relationshipId,
                Iterable<InputProperty> rawProperties)
                throws IOException {
            assert mode == ApplicationMode.CREATE && relationshipId == NULL
                    : "Only CREATE of initial pass relationships is supported";
            return write(Math.min(startNode, endNode), codec.prepareToEncode(startNode, endNode, type, rawProperties));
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
            assert mode == ApplicationMode.CREATE && relationshipId != NULL
                    : "Only CREATE of final pass relationships is supported";
            return write(
                    Math.max(startNode, endNode),
                    codec.prepareToEncode(relationshipId, startNode, endNode, type, properties, propertiesOffloaded));
        }

        @Override
        public void close() throws IOException {
            for (var i = 0; i < ranges.length; i++) {
                var rangeBuffer = rangeBuffers[i];
                if (rangeBuffer != null && rangeBuffer.position() > 0) {
                    var range = ranges[i];
                    range.writeIR(rangeBuffer.flip());

                    ByteBuffers.releaseBuffer(rangeBuffer, memoryTracker);
                    rangeBuffers[i] = null;
                }
            }
        }

        private int write(long nodeIdDecidingRange, int relationshipSize) throws IOException {
            @SuppressWarnings("resource")
            var range = rangeById(nodeIdDecidingRange);
            if (relationshipSize > irWorkerWriterBufferSize) {
                // would never fit in the range buffer so write directly
                var relBuffer = ByteBuffers.allocateDirect(relationshipSize, LITTLE_ENDIAN, memoryTracker);
                try {
                    codec.encode(relBuffer);
                    range.writeIR(relBuffer.flip());
                } finally {
                    ByteBuffers.releaseBuffer(relBuffer, memoryTracker);
                }
            } else {
                var relBuffer = bufferForRange(range.rangeIndex);
                if (relBuffer.remaining() < relationshipSize) {
                    // write existing content out first to clear buffer
                    range.writeIR(relBuffer.flip());
                    relBuffer.clear();
                }

                codec.encode(relBuffer);
            }

            return range.onRelationship();
        }

        private ByteBuffer bufferForRange(int rangeIx) {
            var rangeBuffer = rangeBuffers[rangeIx];
            if (rangeBuffer == null) {
                rangeBuffer = ByteBuffers.allocateDirect(irWorkerWriterBufferSize, LITTLE_ENDIAN, memoryTracker);
                rangeBuffers[rangeIx] = rangeBuffer;
            }
            return rangeBuffer;
        }
    }

    record IRPaths(Path initialPassIR, Path finalPassIR, Path denseIR, Path properties) {
        private static IRPaths create(ImportFilesDataManager filesDataManager, int rangeIx) {
            return new IRPaths(
                    filesDataManager.relationshipsIRForRange(RangedFileType.RELATIONSHIPS_INITIAL, rangeIx),
                    filesDataManager.relationshipsIRForRange(RangedFileType.RELATIONSHIPS_FINAL, rangeIx),
                    filesDataManager.relationshipsIRForRange(RangedFileType.DENSE_RELATIONSHIPS, rangeIx),
                    filesDataManager.relationshipsIRForRange(RangedFileType.RELATIONSHIPS_PROPERTIES, rangeIx));
        }
    }

    /**
     * format:
     * <pre>
     * HEADER 2B [____,_RPO][sstt,eepp]
     * DATA      [relationshipId?][startNode][type][endNode][propertiesSize?][properties?]
     * R: has relationship ID (relationshipId != NULL)
     * P: has properties (propertiesSize > 0)
     * O: properties offloaded
     * s: sizeCode for startNode
     * t: sizeCode for type
     * e: sizeCode for endNode
     * p: sizeCode for properties size
     *
     * For properties:
     * HEADER 1B [kkkk,kkkK]
     * DATA      [key ID?][value]
     * k: key size code or key ID
     * K: key ID is directly in k
     * </pre>
     */
    private static class RelationshipCodec {

        private static final int HEADER_SIZE = Short.BYTES;

        private static final byte MASK_HAS_RELATIONSHIP_ID = 0b100;
        private static final byte MASK_HAS_PROPERTIES = 0b10;
        private static final byte MASK_PROPERTIES_OFFLOADED = 0b1;

        private static final byte SHIFT2 = 2;
        private static final byte SHIFT4 = 4;
        private static final byte SHIFT6 = 6;
        private static final byte TWO_BIT_MASK = 0b11;

        private static final int HEADER_MARK_KEY_ID_NOT_INLINE = 0b10000000;
        private static final int HEADER_KEY_ID_MASK = HEADER_MARK_KEY_ID_NOT_INLINE - 1;

        private final PropertyValueFormat valueFormat;

        private long relationshipId;
        private long startNode;
        private long endNode;
        private int type;
        private boolean hasProperties;
        private boolean propertiesOffloaded;
        private byte startNodeSizeCode;
        private byte typeSizeCode;
        private byte endNodeSizeCode;
        private byte propertiesSizeSizeCode;

        private Iterable<InputProperty> rawProperties;
        private ByteBuffer mergedProperties;

        private RelationshipCodec(VersionCustomizations versionCustomizations) {
            this.valueFormat = PropertyValueFormat.standaloneFormat(versionCustomizations);
        }

        private int prepareToEncode(long startNode, long endNode, int type, Iterable<InputProperty> rawProperties) {
            this.rawProperties = rawProperties;
            this.mergedProperties = null;

            int totalPropsSize = 0;
            for (var property : rawProperties) {
                // for header
                totalPropsSize += VByte.maxBytesForIntCodes() + 1;
                // worst case size for the actual value
                totalPropsSize += Math.toIntExact(valueFormat.worstCaseSize(property.value()));
            }
            return prepareToEncode(NULL, startNode, endNode, type, totalPropsSize, false);
        }

        private int prepareToEncode(
                long relationshipId,
                long startNode,
                long endNode,
                int type,
                ByteBuffer mergedProperties,
                boolean propertiesOffloaded) {
            this.rawProperties = null;
            this.mergedProperties = mergedProperties;
            return prepareToEncode(
                    relationshipId,
                    startNode,
                    endNode,
                    type,
                    mergedProperties == null ? 0 : mergedProperties.remaining(),
                    propertiesOffloaded);
        }

        private int prepareToEncode(
                long relationshipId,
                long startNode,
                long endNode,
                int type,
                int propertiesSize,
                boolean propertiesOffloaded) {
            this.relationshipId = relationshipId;
            this.startNode = startNode;
            this.type = type;
            this.endNode = endNode;
            this.hasProperties = propertiesSize > 0;
            this.propertiesOffloaded = propertiesOffloaded;
            this.startNodeSizeCode = longValueSizeCode(startNode);
            this.typeSizeCode = intValueSizeCode(type);
            this.endNodeSizeCode = longValueSizeCode(endNode);
            this.propertiesSizeSizeCode = hasProperties ? intValueSizeCode(propertiesSize) : 0;
            return Short.BYTES
                    + (relationshipId == NULL ? 0 : Long.BYTES)
                    + sizeOfLongSizeIndex(startNodeSizeCode)
                    + sizeOfIntSizeIndex(typeSizeCode)
                    + sizeOfLongSizeIndex(endNodeSizeCode)
                    + (hasProperties ? sizeOfIntSizeIndex(propertiesSizeSizeCode) + propertiesSize : 0);
        }

        private void encode(ByteBuffer buffer) {
            boolean hasRelationshipId = relationshipId != NULL;

            byte header1 = 0;
            header1 |= hasRelationshipId ? MASK_HAS_RELATIONSHIP_ID : 0;
            header1 |= hasProperties ? MASK_HAS_PROPERTIES : 0;
            header1 |= propertiesOffloaded ? MASK_PROPERTIES_OFFLOADED : 0;

            byte header2 = 0;
            header2 |= (byte) (startNodeSizeCode << SHIFT6);
            header2 |= (byte) (typeSizeCode << SHIFT4);
            header2 |= (byte) (endNodeSizeCode << SHIFT2);
            header2 |= hasProperties ? propertiesSizeSizeCode : 0;

            buffer.put(header1);
            buffer.put(header2);

            if (hasRelationshipId) {
                buffer.putLong(relationshipId);
            }

            encodeLongValue(startNode, startNodeSizeCode, buffer);
            encodeIntValue(type, typeSizeCode, buffer);
            encodeLongValue(endNode, endNodeSizeCode, buffer);

            if (hasProperties) {
                if (hasRelationshipId) {
                    assert mergedProperties != null && mergedProperties.hasRemaining()
                            : "Must have merged properties for final pass relationships";
                    encodeIntValue(mergedProperties.remaining(), propertiesSizeSizeCode, buffer);
                    buffer.put(mergedProperties);
                } else {
                    assert rawProperties != null : "Must have raw properties for final pass relationships";
                    encodeRawProperties(wrapAndRetainByteOrder(buffer));
                }
            }
        }

        private void encodeRawProperties(BlockByteBuffer buffer) {
            int propsSizeOffset = buffer.position();
            buffer.position(propsSizeOffset + sizeOfIntSizeIndex(propertiesSizeSizeCode));

            int beforeProperties = buffer.position();
            for (var rawProperty : rawProperties) {

                int keyId = rawProperty.propertyKeyId();
                boolean inlineKeyId = keyId <= HEADER_KEY_ID_MASK;
                if (inlineKeyId) {
                    buffer.put((byte) keyId);
                } else {
                    byte keyIdSizeCode = intValueSizeCode(keyId);
                    int headerInt = keyIdSizeCode;
                    headerInt |= HEADER_MARK_KEY_ID_NOT_INLINE;
                    byte header = (byte) headerInt;
                    buffer.put(header);
                    encodeIntValue(keyId, keyIdSizeCode, buffer);
                }

                valueFormat.prepare(buffer);
                rawProperty.value().writeTo(valueFormat);
            }

            encodeIntValue(buffer.position() - beforeProperties, propertiesSizeSizeCode, buffer, propsSizeOffset);
        }

        static boolean decode(ByteBuffer buffer, RelationshipsHandler visitor) throws IOException {
            int recordsRead = 0;
            while (canReadRecord(buffer)) {
                byte header1 = buffer.get();
                boolean hasRelationshipId = (header1 & MASK_HAS_RELATIONSHIP_ID) != 0;
                boolean hasProperties = (header1 & MASK_HAS_PROPERTIES) == MASK_HAS_PROPERTIES;
                boolean propertiesOffloaded = (header1 & MASK_PROPERTIES_OFFLOADED) == MASK_PROPERTIES_OFFLOADED;

                byte header2 = buffer.get();
                byte startNodeSizeCode = (byte) ((header2 >> SHIFT6) & TWO_BIT_MASK);
                byte typeSizeCode = (byte) ((header2 >> SHIFT4) & TWO_BIT_MASK);
                byte endNodeSizeCode = (byte) ((header2 >> SHIFT2) & TWO_BIT_MASK);
                byte propertiesSizeSizeCode = (byte) (header2 & TWO_BIT_MASK);

                long relId = hasRelationshipId ? buffer.getLong() : NULL;
                long startNodeId = decodeLongValue(startNodeSizeCode, buffer);
                int type = decodeIntValue(typeSizeCode, buffer);
                long endNodeId = decodeLongValue(endNodeSizeCode, buffer);

                if (hasRelationshipId) {
                    EncodedProperties properties = null;
                    if (hasProperties || propertiesOffloaded) {
                        var propsBuffer =
                                hasProperties ? propertiesSlice(buffer, propertiesSizeSizeCode) : BlockByteBuffer.EMPTY;
                        properties = new EncodedProperties(propsBuffer, propertiesOffloaded);
                        buffer.position(buffer.position() + properties.buffer().limit());
                    }

                    visitor.onRelationship(relId, startNodeId, type, endNodeId, properties);
                } else {
                    visitor.onRelationship(
                            startNodeId,
                            type,
                            endNodeId,
                            hasProperties ? decodeRawProperties(buffer, propertiesSizeSizeCode) : List.of());
                }

                recordsRead++;
            }

            return recordsRead > 0;
        }

        private static boolean canReadRecord(ByteBuffer buffer) {
            var remaining = buffer.remaining();
            if (remaining < HEADER_SIZE) {
                // without the header we'll never be able to read the sizes
                return false;
            }

            int recordStart = buffer.position();
            byte header1 = buffer.get(recordStart);
            byte header2 = buffer.get(recordStart + 1);
            int sizeRequired = HEADER_SIZE;
            if ((header1 & MASK_HAS_RELATIONSHIP_ID) == MASK_HAS_RELATIONSHIP_ID) {
                sizeRequired += Long.BYTES; // rel ID
            }

            sizeRequired += sizeOfLongSizeIndex((byte) ((header2 >> SHIFT6) & TWO_BIT_MASK)); // start
            sizeRequired += sizeOfIntSizeIndex((byte) (header2 >> SHIFT4 & TWO_BIT_MASK)); // type
            sizeRequired += sizeOfLongSizeIndex((byte) ((header2 >> SHIFT2) & TWO_BIT_MASK)); // end

            if ((header1 & MASK_HAS_PROPERTIES) == MASK_HAS_PROPERTIES) {
                byte propSizeSizeCode = (byte) (header2 & TWO_BIT_MASK);
                int sizeOffset = recordStart + sizeRequired;
                sizeRequired += sizeOfIntSizeIndex(propSizeSizeCode); // props size
                if (sizeRequired >= remaining) {
                    // check we can read the actual properties size first
                    return false;
                }

                sizeRequired += decodeIntValue(propSizeSizeCode, buffer, sizeOffset);
            }

            return sizeRequired <= remaining;
        }

        private static BlockByteBuffer propertiesSlice(ByteBuffer buffer, byte propertiesSizeSizeCode) {
            int propertiesSize = decodeIntValue(propertiesSizeSizeCode, buffer);
            int pos = buffer.position();
            return wrapAndRetainByteOrder(buffer.slice(pos, propertiesSize).order(LITTLE_ENDIAN));
        }

        private static List<StorageProperty> decodeRawProperties(ByteBuffer buffer, byte propertiesSizeSizeCode) {
            var propsBuffer = propertiesSlice(buffer, propertiesSizeSizeCode);
            var properties = Lists.mutable.<StorageProperty>empty();
            while (propsBuffer.hasRemaining()) {
                byte header = propsBuffer.get();

                int keyId;
                if ((header & HEADER_MARK_KEY_ID_NOT_INLINE) == HEADER_MARK_KEY_ID_NOT_INLINE) {
                    keyId = decodeIntValue((byte) (header & HEADER_KEY_ID_MASK), propsBuffer);
                } else {
                    keyId = header;
                }

                properties.add(new PropertyKeyValue(keyId, PropertyValueFormat.readStandalone(propsBuffer)));
            }

            // need to update the underlying buffer as the properties are read from a separate  slice
            buffer.position(buffer.position() + propsBuffer.limit());
            return properties;
        }
    }
}
