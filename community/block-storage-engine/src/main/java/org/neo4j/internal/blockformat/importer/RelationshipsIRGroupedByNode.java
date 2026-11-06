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

import static java.lang.Math.toIntExact;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_BYTE_ARRAY;
import static org.neo4j.internal.blockformat.importer.RelationshipsIRGrouping.IR_MARKER_RECORD_SIZE;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.RelationshipsIRPhase;
import org.neo4j.internal.batchimport.cache.LongArray;
import org.neo4j.internal.batchimport.cache.NumberArrayFactories;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.GraphUpdates.SerializationContext;
import org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import org.neo4j.internal.blockformat.importer.NodeIdRange.Range;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.internal.blockformat.importer.RelationshipsIRWriter.RelationshipsIRAndPropertiesWriterFactory;
import org.neo4j.internal.helpers.collection.LfuCache;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.memory.ByteBuffers;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.StorageProperty;

/*
 * Example: 2 ranges × 100 nodes. Input order a,b,c,d,e.
 *
 *     a: (7)-[KNOWS]->(42)     b: (3)-[LIKES]->(180)    c: (42)-[KNOWS]->(7)
 *     d: (7)-[OWNS]->(9)       e: (150)-[KNOWS]->(151)
 *
 *              RANGE 0  (nodes 0..99)            RANGE 1  (nodes 100..199)
 *     ┌───────────────────────────────────┐  ┌──────────────────────────────────┐
 *     │ relationships-0-initial           │  │ relationships-1-initial          │
 *     │  ┌──────────────────────────────┐ │  │  ┌─────────────────────────────┐ │
 *     │  │ a │ 7 →42 │KNOWS│ id=NULL │R │ │  │  │ e │150→151│KNOWS│ id=NULL│R │ │
 *     │  │ b │ 3 →180│LIKES│ id=NULL │R │ │  │  └─────────────────────────────┘ │
 *     │  │ c │42 → 7 │KNOWS│ id=NULL │R │ │  │                                  │
 *     │  │ d │ 7 → 9 │OWNS │ id=NULL │R │ │  │ relationships-1-final   (EMPTY)  │
 *     │  └──────────────────────────────┘ │  │  ← filled while range 0 runs     │
 *     │ relationships-0-final   (EMPTY)   │  │                                  │
 *     └───────────────────────────────────┘  └──────────────────────────────────┘
 *
 *     filed by min(start,end)   ·   INPUT ORDER   ·   id not yet allocated
 *     R = raw, unencoded properties
 *
 *
 * Output:
 *
 * RANGE 0 (nodes 0..99)
 *
 *    localNodesPositions         irPositions  (6 longs/entry, off-heap)
 *    (slot = nodeId - 0,         slot: [ prev │ relId │ start │ end │ type+size │ propPtr ]
 *     default -1)                ────────────────────────────────────────────────────────
 *    ┌────────────────────────┐    0 : [  -1  │  a    │   7   │ 42  │ KNOWS│sz  │  ptr   ]
 *    │ slot  3  (node   3) → 2│    1 : [  -1  │  a    │   7   │ 42  │ KNOWS│sz  │  ptr   ]
 *    │ slot  7  (node   7) → 5│    2 : [  -1  │  b    │   3   │180  │ LIKES│sz  │  ptr   ]
 *    │ slot  9  (node   9) → 6│    3 : [   0  │  c    │  42   │  7  │ KNOWS│sz  │  ptr   ]
 *    │ slot 42  (node  42) → 4│    4 : [   1  │  c    │  42   │  7  │ KNOWS│sz  │  ptr   ]
 *    │ all other slots      -1│    5 : [   3  │  d    │   7   │  9  │ OWNS │sz  │  ptr   ]
 *    └────────────────────────┘    6 : [  -1  │  d    │   7   │  9  │ OWNS │sz  │  ptr   ]
 *
 * RANGE 1 (nodes 100..199)
 *
 *    localNodesPositions               irPositions  (6 longs/entry, off-heap)
 *    (slot = nodeId - 100,             slot: [ prev │ relId │ start │ end │ type+size │ propPtr ]
 *     default -1)                      ────────────────────────────────────────────────────────
 *    ┌────────────────────────┐          0 : [  -1  │  e    │  150  │ 151 │ KNOWS│sz  │  ptr   ]
 *    │ slot 50  (node 150) → 0│          1 : [  -1  │  e    │  150  │ 151 │ KNOWS│sz  │  ptr   ]
 *    │ slot 51  (node 151) → 1│          2 : [  -1  │  b    │    3  │ 180 │ LIKES│sz  │  ptr   ]
 *    │ slot 80  (node 180) → 2│
 *    │ all other slots      -1│
 *    └────────────────────────┘
 */
class RelationshipsIRGroupedByNode implements AutoCloseable {

    /* IR grouping records are laid out as follows
     * [prev 8B...][relId 8B...][startId 8B...][endId 8B...][type 4B...][propsSize 4B...][d 7B...][dddd|dddO]
     * prev: pointer to any previous record for the same node ID
     * relId: relationship ID
     * startId: start node ID
     * endId: end node ID
     * type: relationship type
     * propsSize: properties size
     * d: properties pointer details
     * O: properties offloaded flag
     */
    private static final byte FLAG_PROPERTIES_OFFLOADED = 0b1;
    private static final int TYPE_DETAILS_SHIFT = Integer.SIZE;
    private static final int PROPERTIES_FLAGS_SHIFT = 1;

    private final RelationshipsIRAndPropertiesWriterFactory relationshipsIRFactory;
    private final int rangeIx;
    private final Range range;
    private final ToEncodedProperties propertiesEncoder;
    private final int propertiesBufferSize;
    private final int maxPropertiesBuffers;
    private final LongArray localNodesPositions;
    private final RelationshipsIRGrouping irPositions;
    private final MemoryTracker memoryTracker;

    private RelationshipsIRWriter relationshipsWriter;
    private RelationshipsPropertiesWriter propertiesWriter;
    private RelationshipsPropertiesReader propertiesReader;

    private RelationshipsIRGrouping.Writer irWriter;
    private RelationshipsIRGrouping.Reader irReader;

    RelationshipsIRGroupedByNode(
            RelationshipsIRAndPropertiesWriterFactory relationshipsIRFactory,
            RelationshipsIRGrouping irPositions,
            int rangeIx,
            int propertiesBufferSize,
            int maxPropertiesBuffers,
            SerializationContext serializationContext,
            IdUpdates idUpdates,
            MemoryTracker memoryTracker)
            throws IOException {
        this.relationshipsIRFactory = relationshipsIRFactory;
        this.relationshipsWriter = relationshipsIRFactory.newWriter();
        this.irPositions = irPositions;
        this.rangeIx = rangeIx;
        this.memoryTracker = memoryTracker;
        this.range = relationshipsIRFactory.range(rangeIx);
        this.propertiesEncoder = new ToEncodedProperties(serializationContext, idUpdates, memoryTracker);
        this.propertiesWriter =
                new RelationshipsPropertiesWriter(relationshipsIRFactory, rangeIx, propertiesBufferSize, memoryTracker);
        this.propertiesBufferSize = propertiesBufferSize;
        this.maxPropertiesBuffers = Math.max(maxPropertiesBuffers, 1);
        this.localNodesPositions = NumberArrayFactories.OFF_HEAP.newLongArray(range.size(), -1, memoryTracker);

        this.irWriter = irPositions.writer();
    }

    void addRelationship(long relId, long startNodeId, int type, long endNodeId, List<StorageProperty> properties)
            throws IOException {
        assert relationshipsWriter != null && propertiesWriter != null
                : "Relationships writer must exist when " + "adding relationships to grouping";
        addRelationship(true, relId, startNodeId, type, endNodeId, writeRawProperties(relId, properties));
    }

    void addRelationship(long relId, long startNodeId, int type, long endNodeId, EncodedProperties properties)
            throws IOException {
        assert propertiesWriter != null : "Relationships writer must exist when adding relationships to grouping";
        addRelationship(false, relId, startNodeId, type, endNodeId, writeEncodedProperties(properties));
    }

    void allRelationshipsAdded(RelationshipsIRPhase phase) throws IOException {
        if (phase == RelationshipsIRPhase.INITIAL_PASS) {
            relationshipsWriter.close();
            relationshipsWriter = null;
        } else {
            switchFromWriterToReader();
        }
    }

    Iterator<Relationship> relationships(long nodeId, RelationshipAllocationNotifier notifier) {
        long localNodeIx = range.toRelative(nodeId);
        assert localNodeIx >= 0 && localNodeIx < range.size() : "Invalid node ID provided for range";
        return new Iterator<>() {

            private long irPos = localNodesPositions.get(localNodeIx);

            @Override
            public boolean hasNext() {
                return irPos != -1;
            }

            @Override
            public Relationship next() {
                if (irPos == -1) {
                    throw new NoSuchElementException("No more relationships could be found in the IR");
                }

                try {
                    var irRecord = irReader.get(irPos);

                    long nextPos = irRecord[0];
                    long id = irRecord[1];
                    long startId = irRecord[2];
                    long endId = irRecord[3];
                    long typeAndSizeDetails = irRecord[4];
                    long ptrDetails = irRecord[5];

                    irPos = nextPos;

                    boolean outgoing = nodeId == startId;
                    long otherNodeId = outgoing ? endId : startId;
                    int type = typeFromTypeAndSizeDetails(typeAndSizeDetails);
                    int propertiesSize = propertiesSizeFromTypeAndSizeDetails(typeAndSizeDetails);
                    boolean propertiesOffloaded = propertiesOffloadedFromPointerDetails(ptrDetails);

                    notifier.onBeforeAllocation(propertiesSize);

                    if (propertiesSize == 0) {
                        return Relationship.create(
                                id,
                                nodeId,
                                otherNodeId,
                                type,
                                outgoing,
                                propertiesOffloaded ? EMPTY_BYTE_ARRAY : null,
                                propertiesOffloaded);
                    } else {
                        long propertiesPtr = positionFromPointerDetails(ptrDetails);
                        return Relationship.create(
                                id,
                                nodeId,
                                otherNodeId,
                                type,
                                outgoing,
                                propertiesReader.fetch(propertiesPtr, propertiesSize),
                                propertiesOffloaded);
                    }
                } catch (IOException ex) {
                    throw new UncheckedIOException(ex);
                }
            }
        };
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(
                irReader,
                irWriter,
                propertiesEncoder,
                propertiesWriter,
                propertiesReader,
                localNodesPositions,
                relationshipsWriter);
    }

    /**
     * Callback interface used to perform any store writing/flushing before allocating the properties for a relationship.
     */
    interface RelationshipAllocationNotifier {
        /**
         * @param propertiesSize the size of the properties about to be allocated to a relationships
         * @throws IOException if unable to perform the size check
         */
        void onBeforeAllocation(int propertiesSize) throws IOException;
    }

    static long memoryRequirementsPerRange(long nodesPerRange, long relationshipsPerRange) {
        return (nodesPerRange * Long.BYTES) + relationshipMemoryRequirementsPerRange(relationshipsPerRange);
    }

    static long relationshipMemoryRequirementsPerRange(long relationshipsPerRange) {
        return 2 * (relationshipsPerRange * IR_MARKER_RECORD_SIZE);
    }

    private long ownerId(boolean initialPassRelationship, long startNodeId, long endNodeId) {
        boolean startInRange = range.covers(startNodeId);
        boolean endInRange = range.covers(endNodeId);
        if (startInRange && endInRange) {
            return initialPassRelationship ? Math.min(startNodeId, endNodeId) : Math.max(startNodeId, endNodeId);
        } else {
            return startInRange ? startNodeId : endNodeId;
        }
    }

    private void addRelationship(
            boolean initialPassRelationship,
            long relId,
            long startNodeId,
            int type,
            long endNodeId,
            MergedProperties properties)
            throws IOException {
        assert relId != BlockConstants.NULL : "Relationships IDs must be allocated when sorting";
        long ownerId = ownerId(initialPassRelationship, startNodeId, endNodeId);
        long otherId = ownerId == startNodeId ? endNodeId : startNodeId;
        boolean bothNodesInSameRange = range.covers(otherId);

        if (initialPassRelationship && !bothNodesInSameRange) {
            relationshipsWriter.writeFinal(
                    ApplicationMode.CREATE,
                    startNodeId,
                    endNodeId,
                    type,
                    relId,
                    properties == null ? null : properties.buffer.raw(),
                    properties != null && properties.propertiesOffloaded);
        }

        long typeAndSizeDetails;
        long pointerDetails;
        if (properties == null) {
            typeAndSizeDetails = typeAndSizeDetails(type, 0);
            pointerDetails = 0;
        } else {
            typeAndSizeDetails = typeAndSizeDetails(type, properties.propertiesSize);
            pointerDetails = pointerDetails(properties.propertiesPtr, properties.propertiesOffloaded);
        }

        updateIr(
                toIntExact(ownerId - range.fromInclusive()),
                relId,
                startNodeId,
                endNodeId,
                typeAndSizeDetails,
                pointerDetails);

        if (bothNodesInSameRange && otherId != ownerId) {
            updateIr(
                    toIntExact(otherId - range.fromInclusive()),
                    relId,
                    startNodeId,
                    endNodeId,
                    typeAndSizeDetails,
                    pointerDetails);
        }
    }

    private long typeAndSizeDetails(int type, int propertiesSize) {
        long details = (long) type << TYPE_DETAILS_SHIFT;
        details |= propertiesSize;
        return details;
    }

    private long pointerDetails(long propertiesPtr, boolean propertiesOffloaded) {
        if (propertiesPtr == MergedProperties.SKIP_POINTER) {
            return FLAG_PROPERTIES_OFFLOADED;
        }

        long details = propertiesPtr << PROPERTIES_FLAGS_SHIFT;
        details |= propertiesOffloaded ? FLAG_PROPERTIES_OFFLOADED : 0;
        return details;
    }

    private long positionFromPointerDetails(long ptrDetails) {
        return ptrDetails >> PROPERTIES_FLAGS_SHIFT;
    }

    private boolean propertiesOffloadedFromPointerDetails(long ptrDetails) {
        return (ptrDetails & FLAG_PROPERTIES_OFFLOADED) == FLAG_PROPERTIES_OFFLOADED;
    }

    private int typeFromTypeAndSizeDetails(long details) {
        return (int) (details >> TYPE_DETAILS_SHIFT);
    }

    private int propertiesSizeFromTypeAndSizeDetails(long details) {
        return (int) details;
    }

    private void updateIr(
            int ownerId, long idInIr, long startNodeId, long endNodeId, long typeAndPropertiesSize, long propertiesPtr)
            throws IOException {
        long previousRecordPtr = localNodesPositions.get(ownerId);
        long recordPtr =
                irWriter.set(previousRecordPtr, idInIr, startNodeId, endNodeId, typeAndPropertiesSize, propertiesPtr);
        localNodesPositions.set(ownerId, recordPtr);
    }

    private MergedProperties writeRawProperties(long id, List<StorageProperty> props) throws IOException {
        return props.isEmpty() ? null : writeEncodedProperties(propertiesEncoder.convert(id, props));
    }

    private MergedProperties writeEncodedProperties(EncodedProperties encodedProperties) throws IOException {
        if (encodedProperties == null) {
            return null;
        }

        return propertiesWriter.write(encodedProperties);
    }

    private void switchFromWriterToReader() throws IOException {
        irWriter.close();
        irWriter = null;
        irReader = irPositions.reader();

        long highPropertiesPtr = propertiesWriter.highPropertiesPtr();
        if (highPropertiesPtr == 0) {
            return;
        }

        int bufferCount = toIntExact(Math.ceilDiv(highPropertiesPtr, propertiesBufferSize));

        var writer = propertiesWriter;
        propertiesWriter = null;
        try (writer) {
            writer.flush();
        }

        if (bufferCount > maxPropertiesBuffers) {
            propertiesReader = new LfuBackedReader(
                    relationshipsIRFactory,
                    rangeIx,
                    propertiesBufferSize,
                    maxPropertiesBuffers,
                    highPropertiesPtr,
                    memoryTracker);
        } else {
            propertiesReader = new ArrayBackedReader(
                    relationshipsIRFactory, rangeIx, propertiesBufferSize, highPropertiesPtr, memoryTracker);
        }
    }

    private static int bufferIndex(long propertiesPtr, int bufferSize) {
        return (int) (propertiesPtr / bufferSize);
    }

    private static int bufferOffset(long propertiesPtr, int bufferSize) {
        return (int) (propertiesPtr % bufferSize);
    }

    private record MergedProperties(
            BlockByteBuffer buffer, int propertiesSize, long propertiesPtr, boolean propertiesOffloaded) {
        private static final long SKIP_POINTER = -1;

        private static MergedProperties offloaded() {
            return new MergedProperties(BlockByteBuffer.EMPTY, 0, SKIP_POINTER, true);
        }
    }

    private static class RelationshipsPropertiesWriter implements AutoCloseable {

        private final StoreChannel propertiesChannel;
        private final ByteBuffer propertiesBuffer;
        private final MemoryTracker memoryTracker;

        private long highestWrittenPropertiesPtr;

        private RelationshipsPropertiesWriter(
                RelationshipsIRAndPropertiesWriterFactory relationshipsIR,
                int rangeIx,
                int propertiesBufferSize,
                MemoryTracker memoryTracker)
                throws IOException {
            this.propertiesChannel = relationshipsIR.openPropertiesChannel(rangeIx);
            this.memoryTracker = memoryTracker;
            this.propertiesBuffer =
                    ByteBuffers.allocateDirect(propertiesBufferSize, ByteOrder.LITTLE_ENDIAN, memoryTracker);
        }

        long highPropertiesPtr() {
            return highestWrittenPropertiesPtr + propertiesBuffer.position();
        }

        void flush() throws IOException {
            if (propertiesBuffer.position() > 0) {
                writePropertiesToChannel(propertiesBuffer.flip());
                propertiesBuffer.clear();
            }
        }

        private MergedProperties write(EncodedProperties encodedProperties) throws IOException {
            if (encodedProperties == null) {
                return null;
            }

            var properties = encodedProperties.buffer();
            int propertiesSize = properties.remaining();
            if (propertiesSize == 0) {
                assert encodedProperties.offloaded() : "Must be offloaded properties if buffer is empty";
                return MergedProperties.offloaded();
            }

            if (propertiesSize > propertiesBuffer.capacity()) {
                // anything still buffered belongs before this record in the pointer space, so it has to land first
                flush();
                long ptr = highPropertiesPtr();
                writePropertiesToChannel(properties.raw());
                return new MergedProperties(properties.flip(), propertiesSize, ptr, encodedProperties.offloaded());
            }

            if (propertiesBuffer.remaining() < propertiesSize) {
                flush();
            }

            long ptr = highPropertiesPtr();
            propertiesBuffer.put(properties.raw());
            return new MergedProperties(properties.flip(), propertiesSize, ptr, encodedProperties.offloaded());
        }

        private void writePropertiesToChannel(ByteBuffer buffer) throws IOException {
            highestWrittenPropertiesPtr += buffer.remaining();
            propertiesChannel.writeAll(buffer);
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(propertiesChannel, () -> ByteBuffers.releaseBuffer(propertiesBuffer, memoryTracker));
        }
    }

    private abstract static class RelationshipsPropertiesReader implements AutoCloseable {

        protected final int bufferSize;

        private RelationshipsPropertiesReader(int bufferSize) {
            this.bufferSize = bufferSize;
        }

        final byte[] fetch(long propertiesPtr, int propertiesSize) {
            var bytes = new byte[propertiesSize];

            int ix = bufferIndex(propertiesPtr, bufferSize);
            int offset = bufferOffset(propertiesPtr, bufferSize);
            int dstPosition = 0;
            while (dstPosition < propertiesSize) {
                int bytesToFetch = Math.min(propertiesSize - dstPosition, bufferSize - offset);
                bufferAtIndex(ix++).get(offset, bytes, dstPosition, bytesToFetch);
                dstPosition += bytesToFetch;
                offset = 0;
            }

            return bytes;
        }

        abstract ByteBuffer bufferAtIndex(int index);

        @Override
        public abstract void close() throws IOException;
    }

    private static class ArrayBackedReader extends RelationshipsPropertiesReader {

        private final MemoryTracker memoryTracker;

        private final ByteBuffer[] propertiesBuffers;

        private ArrayBackedReader(
                RelationshipsIRAndPropertiesWriterFactory relationshipsIRFactory,
                int rangeIx,
                int bufferSize,
                long totalPropertiesBytes,
                MemoryTracker memoryTracker)
                throws IOException {
            super(bufferSize);
            this.memoryTracker = memoryTracker;
            this.propertiesBuffers =
                    fillBuffers(relationshipsIRFactory, rangeIx, bufferSize, totalPropertiesBytes, memoryTracker);
        }

        @Override
        ByteBuffer bufferAtIndex(int index) {
            return propertiesBuffers[index];
        }

        @Override
        public void close() {
            for (var buffer : propertiesBuffers) {
                ByteBuffers.releaseBuffer(buffer, memoryTracker);
            }
        }

        private static ByteBuffer[] fillBuffers(
                RelationshipsIRAndPropertiesWriterFactory relationshipsIRFactory,
                int rangeIx,
                int bufferSize,
                long totalPropertiesBytes,
                MemoryTracker memoryTracker)
                throws IOException {
            var propertiesBuffers = new ByteBuffer[toIntExact(Math.ceilDiv(totalPropertiesBytes, bufferSize))];
            try (var propertiesChannel = relationshipsIRFactory.openPropertiesChannel(rangeIx)) {
                long remaining = totalPropertiesBytes;
                for (int i = 0; i < propertiesBuffers.length; i++) {
                    var buffer = ByteBuffers.allocateDirect(bufferSize, ByteOrder.LITTLE_ENDIAN, memoryTracker);
                    buffer.limit(toIntExact(Math.min(remaining, bufferSize)));
                    propertiesChannel.readAll(buffer);
                    remaining -= buffer.limit();
                    propertiesBuffers[i] = buffer;
                }
            }
            return propertiesBuffers;
        }
    }

    private static class LfuBackedReader extends RelationshipsPropertiesReader {

        protected final StoreChannel propertiesChannel;
        private final long totalPropertiesBytes;
        private final MemoryTracker memoryTracker;

        private final LfuCache<Integer, ByteBuffer> propertiesChunksCache;

        private LfuBackedReader(
                RelationshipsIRAndPropertiesWriterFactory relationshipsIRFactory,
                int rangeIx,
                int bufferSize,
                int loaderSlotCount,
                long totalPropertiesBytes,
                MemoryTracker memoryTracker)
                throws IOException {
            super(bufferSize);
            this.propertiesChannel = relationshipsIRFactory.openPropertiesChannel(rangeIx);
            this.totalPropertiesBytes = totalPropertiesBytes;
            this.memoryTracker = memoryTracker;
            this.propertiesChunksCache = new LfuCache<>(
                    "RelationshipsIRPropertiesLoader",
                    loaderSlotCount,
                    (slot, buffer) -> ByteBuffers.releaseBuffer(buffer, memoryTracker));
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(propertiesChunksCache::clear, propertiesChannel);
        }

        @Override
        ByteBuffer bufferAtIndex(int index) {
            return propertiesChunksCache.computeIfAbsent(index, slot -> {
                try {
                    var slotBuffer = ByteBuffers.allocateDirect(bufferSize, ByteOrder.LITTLE_ENDIAN, memoryTracker);
                    long position = (long) slot * bufferSize;
                    slotBuffer.limit(toIntExact(Math.min(totalPropertiesBytes - position, bufferSize)));
                    propertiesChannel.readAll(slotBuffer, position);
                    return slotBuffer;
                } catch (IOException ex) {
                    throw new UncheckedIOException(ex);
                }
            });
        }
    }
}
