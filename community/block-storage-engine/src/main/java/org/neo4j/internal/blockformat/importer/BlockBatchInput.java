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

import static java.lang.Long.min;
import static org.neo4j.internal.blockformat.BlockNodeCursor.BlockCursorType.IMPORT;
import static org.neo4j.io.IOUtils.closeAll;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.Closeable;
import java.io.IOException;
import org.neo4j.batchimport.api.InputIterable;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.ReadBehaviour;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.batchimport.api.input.InputEntityVisitor;
import org.neo4j.batchimport.api.input.PropertySizeCalculator;
import org.neo4j.batchimport.api.input.ReadableGroups;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.BlockRelationshipScanCursor;
import org.neo4j.internal.blockformat.BlockStatistics;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer;
import org.neo4j.internal.blockformat.InternalErrorTracer;
import org.neo4j.internal.blockformat.LayoutBasedCursorSelector;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.StorageEntityCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.token.api.TokenNotFoundException;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

public class BlockBatchInput implements Input {
    protected final Stores stores;
    private final ReadBehaviour readBehaviour;
    private final boolean compactNodeIdSpace;
    protected final MemoryTracker memoryTracker;
    private final long firstNodeId;
    private final boolean actualNodeIds;
    private final Groups groups;
    private final Group inputGroup;
    private final TokenHolders tokenHolders;
    private final boolean containsVectorData;
    private final boolean actualRelationshipIds;

    /**
     * @param stores {@link Stores} to extract and stream from e.g. {@link #nodes(Collector)} and {@link #relationships(Collector)}.
     * This instance will be closed in {@link #close()}.
     * @param readBehaviour controlling what's included and how to handle errors during reading.
     * @param compactNodeIdSpace if {@code false} then nodes will be forwarded to {@link InputEntityVisitor} accompanied
     * its original ID, otherwise the visitor will need to allocate new node IDs.
     * @param memoryTracker tracking memory.
     * @param contextFactory for tracking cursor access.
     * @param firstNodeId ID of the first node to read (typically 0).
     * @param actualNodeIds whether to make use of the {@link IdType#ACTUAL} id type, otherwise {@link IdType#INTEGER}
     * is used.
     * @param actualRelationshipIds whether to keep the actual relationship IDs from the source db.
     * WARNING: this should only be used for incremental 'merge' stage where those relationship IDs have already
     * been decided by a previous import.
     */
    public BlockBatchInput(
            Stores stores,
            ReadBehaviour readBehaviour,
            boolean compactNodeIdSpace,
            MemoryTracker memoryTracker,
            CursorContextFactory contextFactory,
            long firstNodeId,
            boolean actualNodeIds,
            boolean actualRelationshipIds) {
        this(
                stores,
                readBehaviour,
                compactNodeIdSpace,
                memoryTracker,
                contextFactory,
                firstNodeId,
                actualNodeIds,
                actualRelationshipIds,
                stores.vectorStores.containsVectorData());
    }

    /**
     * @param stores {@link Stores} to extract and stream from e.g. {@link #nodes(Collector)} and {@link #relationships(Collector)}.
     * This instance will be closed in {@link #close()}.
     * @param readBehaviour controlling what's included and how to handle errors during reading.
     * @param compactNodeIdSpace if {@code false} then nodes will be forwarded to {@link InputEntityVisitor} accompanied
     * its original ID, otherwise the visitor will need to allocate new node IDs.
     * @param memoryTracker tracking memory.
     * @param contextFactory for tracking cursor access.
     * @param firstNodeId ID of the first node to read (typically 0).
     * @param actualNodeIds whether to make use of the {@link IdType#ACTUAL} id type, otherwise {@link IdType#INTEGER}
     * is used.
     * @param actualRelationshipIds whether to keep the actual relationship IDs from the source db.
     * WARNING: this should only be used for incremental 'merge' stage where those relationship IDs have already
     * been decided by a previous import.
     * @param containsVectorData whether the store contains vector data.
     */
    protected BlockBatchInput(
            Stores stores,
            ReadBehaviour readBehaviour,
            boolean compactNodeIdSpace,
            MemoryTracker memoryTracker,
            CursorContextFactory contextFactory,
            long firstNodeId,
            boolean actualNodeIds,
            boolean actualRelationshipIds,
            boolean containsVectorData) {
        this.actualRelationshipIds = actualRelationshipIds;
        assert !actualNodeIds || !compactNodeIdSpace;
        this.stores = stores;
        this.compactNodeIdSpace = compactNodeIdSpace;
        this.readBehaviour = readBehaviour;
        this.memoryTracker = memoryTracker;
        this.firstNodeId = firstNodeId;
        this.actualNodeIds = actualNodeIds;
        this.groups = new Groups();
        this.inputGroup = groups.getOrCreate(null);
        try (var cursorContext = contextFactory.create("Load tokens")) {
            this.tokenHolders = stores.loadTokens(cursorContext);
        }
        this.containsVectorData = containsVectorData;
    }

    @Override
    public InputIterable nodes(Collector badCollector) {
        int nodeBatchSize = stores.x1Store.recordUnitsPerPage() * 10;
        long highId = stores.x1Store.getHighId();
        return () -> new Iterator(nodeBatchSize, firstNodeId, highId) {
            @Override
            public InputChunk newChunk() {
                return new NodeChunk(
                        stores,
                        compactNodeIdSpace,
                        actualNodeIds,
                        readBehaviour,
                        memoryTracker,
                        inputGroup,
                        tokenHolders,
                        newPropertiesReader());
            }
        };
    }

    @Override
    public InputIterable relationships(Collector badCollector) {
        // Unlike Record Store that we can scan the relationships on itself, in Block Format all the relationships
        // are accessed via nodes (BlockRelationshipScanCursor works this way), either because they're embedded in the
        // X1 record of the node or we need to go through X1->XD to find them.
        // This is why it looks like we're still looping over nodes here.

        // We also keep nodeBatchSize as UnitsPerPage (instead of x10 as in nodes()) because one node will usually have
        // multiple relationships, so we still have a bigger batch of them.
        int nodeBatchSize = stores.x1Store.recordUnitsPerPage();
        long highId = stores.x1Store.getHighId();
        return () -> new Iterator(nodeBatchSize, 0, highId) {
            @Override
            public InputChunk newChunk() {
                return new RelsChunk(
                        stores,
                        readBehaviour,
                        memoryTracker,
                        inputGroup,
                        tokenHolders,
                        newPropertiesReader(),
                        actualRelationshipIds);
            }
        };
    }

    @Override
    public IdType idType() {
        return actualNodeIds ? IdType.ACTUAL : IdType.INTEGER;
    }

    @Override
    public ReadableGroups groups() {
        return groups;
    }

    @Override
    public Estimates validateAndEstimate(PropertySizeCalculator valueSizeCalculator, int numberOfThreads) {
        return validateAndEstimate(stores, valueSizeCalculator);
    }

    @Override
    public boolean containsVectorData() {
        return containsVectorData;
    }

    protected Estimates validateAndEstimate(Stores stores, PropertySizeCalculator valueSizeCalculator) {
        // Use our statistics gathering to allow for some finger-in-air estimates for what we're about to see
        var statistics = new BlockStatistics(stores, EmptyMemoryTracker.INSTANCE);
        var numberOfNodes = stores.x1Store.getHighId() - firstNodeId;
        var numberOfRelationships =
                stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT);
        try {
            var nodeStats = statistics.gatherNodeStats(0, 100_000, ProgressMonitorFactory.NONE);
            var relationshipStats = statistics.gatherRelationshipStats(0, 100_000, ProgressMonitorFactory.NONE);

            // Estimates, not super accurate since we're not accounting for deleted nodes, and we're extrapolating
            // from a potentially small sub-set of the data
            var numberOfNodeProperties =
                    (long) (numberOfNodes * nodeStats.propertiesCounts().averageCountPerRegister());
            var numberOfRelationshipProperties = (long) (numberOfRelationships
                    * relationshipStats.propertiesCounts().averageCountPerRegister());
            var nodePropertiesSize =
                    (long) (numberOfNodes * nodeStats.propertiesDataSizes().averageCountPerRegister()
                            + numberOfNodes * nodeStats.bigValuesSizes().averageCountPerRegister());
            var relationshipPropertiesSize = (long) (numberOfRelationships
                            * relationshipStats.propertiesDataSizes().averageCountPerRegister()
                    + numberOfRelationships * relationshipStats.bigValuesSizes().averageCountPerRegister());
            var numberOfNodeLabels =
                    (long) (numberOfNodes * nodeStats.nodeLabelCounts().averageCountPerRegister());

            return Estimates.knownEstimates(
                    numberOfNodes,
                    numberOfRelationships,
                    numberOfNodeProperties,
                    numberOfRelationshipProperties,
                    nodePropertiesSize,
                    relationshipPropertiesSize,
                    numberOfNodeLabels);
        } catch (Exception e) {
            // The store isn't alright, so do some other estimation based on less/other data from the store
            var numberOfNodeProperties = numberOfNodes * 5;
            return Estimates.knownEstimates(
                    numberOfNodes,
                    numberOfRelationships,
                    numberOfNodeProperties,
                    numberOfRelationships,
                    numberOfNodeProperties * 10,
                    numberOfRelationships * 10,
                    numberOfNodes);
        }
    }

    @Override
    public void close() {
        stores.close();
    }

    protected PropertiesReader newPropertiesReader() {
        return new DefaultPropertiesReader(stores, memoryTracker);
    }

    protected interface PropertiesReader extends Closeable {
        BlockPropertyCursor properties(BlockNodeCursor node);

        BlockPropertyCursor properties(BlockRelationshipScanCursor relationship);
    }

    private static class DefaultPropertiesReader implements PropertiesReader {
        private final BlockPropertyCursor propertyCursor;
        private final StoreCursors storeCursors;

        DefaultPropertiesReader(Stores stores, MemoryTracker memoryTracker) {
            this.storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
            this.propertyCursor = stores.cursorSelector()
                    .propertyCursor(
                            InternalErrorTracer.NO_TRACER,
                            stores,
                            CursorAccessPatternTracer.NO_TRACING,
                            NULL_CONTEXT,
                            storeCursors,
                            memoryTracker);
        }

        @Override
        public BlockPropertyCursor properties(BlockNodeCursor node) {
            return readProperties(node);
        }

        @Override
        public BlockPropertyCursor properties(BlockRelationshipScanCursor relationship) {
            return readProperties(relationship);
        }

        private BlockPropertyCursor readProperties(StorageEntityCursor source) {
            source.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
            return propertyCursor;
        }

        @Override
        public void close() throws IOException {
            closeAll(propertyCursor, storeCursors);
        }
    }

    abstract static class Iterator implements InputIterator {
        private final int batchSize;
        private final long highId;
        private long id;

        Iterator(int batchSize, long firstId, long highId) {
            this.batchSize = batchSize;
            this.highId = highId;
            this.id = firstId;
        }

        @Override
        public synchronized boolean next(InputChunk chunk) {
            if (id >= highId) {
                return false;
            }
            long startId = id;
            id = min(highId, startId + batchSize);
            ((Chunk) chunk).setChunkRange(startId, id);
            return true;
        }

        @Override
        public void close() {}
    }

    abstract static class Chunk implements InputChunk {
        abstract void setChunkRange(long startId, long endId);
    }

    static class NodeChunk extends Chunk {
        private final boolean compactNodeStore;
        private final StoreCursors storeCursors;
        private final BlockNodeCursor nodeCursor;
        private final PropertiesReader propertiesReader;
        private final TokenHolders tokenHolders;
        private final ReadBehaviour readBehaviour;
        private final boolean actualNodeIds;
        private final Group group;

        NodeChunk(
                Stores stores,
                boolean compactNodeStore,
                boolean actualNodeIds,
                ReadBehaviour readBehaviour,
                MemoryTracker memoryTracker,
                Group group,
                TokenHolders tokenHolders,
                PropertiesReader propertiesReader) {
            this.actualNodeIds = actualNodeIds;
            this.group = group;
            this.compactNodeStore = compactNodeStore;
            this.storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
            this.nodeCursor = stores.cursorSelector()
                    .nodeCursor(
                            InternalErrorTracer.NO_TRACER,
                            stores,
                            CursorAccessPatternTracer.NO_TRACING,
                            NULL_CONTEXT,
                            storeCursors,
                            memoryTracker,
                            IMPORT);
            this.propertiesReader = propertiesReader;
            this.tokenHolders = tokenHolders;
            this.readBehaviour = readBehaviour;
        }

        @Override
        void setChunkRange(long startId, long endId) {
            nodeCursor.scanRange(startId, endId);
        }

        @Override
        public boolean next(InputEntityVisitor entity) {
            try {
                while (nodeCursor.next()) {
                    var labelNames = readLabelNames();
                    var nodeId = nodeCursor.entityReference();
                    if (readBehaviour.shouldIncludeNode(nodeId, labelNames)) {
                        labelNames = readBehaviour.filterLabels(labelNames);

                        if (actualNodeIds) {
                            entity.id(nodeId);
                        } else if (compactNodeStore) {
                            // this is the variant where the target store will generate new IDs
                            entity.id(nodeId, group);
                        } else {
                            // this is the variant where read node ID will map 1-to-1 with created node ID
                            entity.id(nodeId, group, cursorContext -> nodeId);
                        }

                        entity.labels(labelNames);
                        readProperties(labelNames, entity);
                        entity.endOfEntity();
                        return true;
                    }
                }
                return false;
            } catch (Throwable e) {
                entity.reset();
                readBehaviour.removed();
                readBehaviour.error(e, "Error reading node: %d", nodeCursor.entityReference());
                return true;
            }
        }

        private void readProperties(String[] labelNames, InputEntityVisitor entity) {
            try {
                var propertyCursor = propertiesReader.properties(nodeCursor);
                while (propertyCursor.next()) {
                    var propertyKeyId = propertyCursor.propertyKey();
                    String propertyKey = null;
                    try {
                        propertyKey = tokenHolders
                                .propertyKeyTokens()
                                .getTokenById(propertyKeyId)
                                .name();
                        if (readBehaviour.shouldIncludeNodeProperty(propertyKey, labelNames, true)) {
                            Value value = propertyCursor.propertyValue();
                            if (value != Values.NO_VALUE) {
                                entity.property(propertyKey, value, false);
                            } else {
                                readBehaviour.error(
                                        "Couldn't read property value for node:%d keyId:%d key:'%s'",
                                        nodeCursor.entityReference(), propertyKeyId, propertyKey);
                            }
                        }
                    } catch (Exception e) {
                        if (propertyKey == null) {
                            readBehaviour.error(
                                    e,
                                    "Couldn't read property name for node:%d keyId:%d",
                                    nodeCursor.entityReference(),
                                    propertyKeyId);
                        } else {
                            readBehaviour.error(
                                    e,
                                    "Couldn't read property value for node:%d keyId:%d key:'%s'",
                                    nodeCursor.entityReference(),
                                    propertyKeyId,
                                    propertyKey);
                        }
                    }
                }
            } catch (Exception e) {
                readBehaviour.error(e, "Couldn't read any properties for node:%d", nodeCursor.entityReference());
            }
        }

        private String[] readLabelNames() throws TokenNotFoundException {
            var labelIds = nodeCursor.labels();
            var labelNames = new String[labelIds.length];
            for (int i = 0; i < labelIds.length; i++) {
                labelNames[i] =
                        tokenHolders.labelTokens().getTokenById(labelIds[i]).name();
            }
            return labelNames;
        }

        @Override
        public void close() throws IOException {
            closeAll(nodeCursor, propertiesReader, storeCursors);
        }
    }

    static class RelsChunk extends Chunk {
        private final StoreCursors storeCursors;
        private final boolean actualRelationshipIds;
        private final BlockRelationshipScanCursor relationshipScanCursor;
        private final PropertiesReader propertiesReader;
        private final TokenHolders tokenHolders;
        private final ReadBehaviour readBehaviour;
        private final Group group;

        // To avoid doing unnecessary look-ups for the type name string from the token id,
        // we cache the last result. This works well because we read relationships grouped
        // by their type.
        private int mostRecentlyFoundRelationshipTypeId = TokenConstants.NO_TOKEN;
        private String mostRecentlyFoundRelationshipTypeName;

        RelsChunk(
                Stores stores,
                ReadBehaviour readBehaviour,
                MemoryTracker memoryTracker,
                Group group,
                TokenHolders tokenHolders,
                PropertiesReader propertiesReader,
                boolean actualRelationshipIds) {
            this.storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
            this.actualRelationshipIds = actualRelationshipIds;
            LayoutBasedCursorSelector cursorSelector = stores.cursorSelector();
            this.relationshipScanCursor = cursorSelector.relationshipScanCursor(
                    InternalErrorTracer.NO_TRACER,
                    stores,
                    CursorAccessPatternTracer.NO_TRACING,
                    NULL_CONTEXT,
                    storeCursors,
                    memoryTracker);
            this.propertiesReader = propertiesReader;
            this.tokenHolders = tokenHolders;
            this.readBehaviour = readBehaviour;
            this.group = group;
        }

        @Override
        void setChunkRange(long startId, long endId) {
            relationshipScanCursor.scanRange(startId, endId);
        }

        @Override
        public boolean next(InputEntityVisitor entity) throws IOException {
            boolean hasNextRel = false;
            String typeName = "";
            try {
                while (relationshipScanCursor.next()) {
                    typeName = getTypeName(relationshipScanCursor.type());
                    if (readBehaviour.shouldIncludeRelationship(
                            relationshipScanCursor.sourceNodeReference(),
                            relationshipScanCursor.targetNodeReference(),
                            relationshipScanCursor.entityReference(),
                            typeName)) {
                        hasNextRel = true;
                        break;
                    }
                }
            } catch (Throwable t) {
                readBehaviour.removed();
                readBehaviour.error(t, "Error reading relationship: %d", relationshipScanCursor.entityReference());
                // This probably means we hit some corrupted relationship nodes, so we'll try to
                // just skip to the next node and let subsequent next() calls to continue from there
                // if there are more nodes available.
                while (true) {
                    try {
                        return relationshipScanCursor.skipNode();
                    } catch (Throwable st) {
                        readBehaviour.error(st, "Error skip to node: %d", relationshipScanCursor.sourceNodeReference());
                        // Since skipNode() might fail because of corruption, we keep trying until we get either
                        // a return value, that we can return here.
                    }
                }
            }

            if (hasNextRel) {
                if (actualRelationshipIds) {
                    entity.id(relationshipScanCursor.entityReference());
                }
                entity.type(typeName);
                entity.startId(relationshipScanCursor.sourceNodeReference(), group);
                entity.endId(relationshipScanCursor.targetNodeReference(), group);
                readProperties(entity, typeName);
                entity.endOfEntity();
                return true;
            }
            return false;
        }

        private String getTypeName(int typeId) throws TokenNotFoundException {
            if (typeId == mostRecentlyFoundRelationshipTypeId) {
                return mostRecentlyFoundRelationshipTypeName;
            }
            mostRecentlyFoundRelationshipTypeName =
                    tokenHolders.relationshipTypeTokens().getTokenById(typeId).name();
            mostRecentlyFoundRelationshipTypeId = typeId;
            return mostRecentlyFoundRelationshipTypeName;
        }

        private void readProperties(InputEntityVisitor entity, String typeName) {
            try {
                var propertyCursor = propertiesReader.properties(relationshipScanCursor);
                while (propertyCursor.next()) {
                    var propertyKeyId = propertyCursor.propertyKey();
                    String propertyKey = null;
                    try {
                        propertyKey = tokenHolders
                                .propertyKeyTokens()
                                .getTokenById(propertyKeyId)
                                .name();
                        if (readBehaviour.shouldIncludeRelationshipProperty(propertyKey, typeName)) {
                            Value value = propertyCursor.propertyValue();
                            if (value != Values.NO_VALUE) {
                                entity.property(propertyKey, value, false);
                            } else {
                                readBehaviour.error(
                                        "Couldn't read property value for relationship:%d keyId:%d key:'%s'",
                                        relationshipScanCursor.entityReference(), propertyKeyId, propertyKey);
                            }
                        }
                    } catch (Exception e) {
                        if (propertyKey == null) {
                            readBehaviour.error(
                                    e,
                                    "Couldn't read property name for relationship:%d keyId:%d",
                                    relationshipScanCursor.entityReference(),
                                    propertyKeyId);
                        } else {
                            readBehaviour.error(
                                    e,
                                    "Couldn't read property value for relationship:%d keyId:%d key:'%s'",
                                    relationshipScanCursor.entityReference(),
                                    propertyKeyId,
                                    propertyKey);
                        }
                        break;
                    }
                }
            } catch (Exception e) {
                readBehaviour.error(
                        e,
                        "Couldn't read any properties for relationship:%d",
                        relationshipScanCursor.entityReference());
            }
        }

        @Override
        public void close() throws IOException {
            closeAll(storeCursors, relationshipScanCursor, propertiesReader);
        }
    }
}
