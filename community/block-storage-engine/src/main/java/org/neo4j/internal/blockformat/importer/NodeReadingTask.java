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

import static org.neo4j.token.api.TokenConstants.NO_TOKEN;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongPredicate;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.map.primitive.ImmutableIntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.ImmutableLongSet;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper.Getter;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens.Client;
import org.neo4j.internal.blockformat.importer.CsvNodeAllColumnsReader.RowVisitor;
import org.neo4j.internal.blockformat.importer.RelationshipsToImportLater.NodeMarker;
import org.neo4j.internal.blockformat.importer.SchemaEntryWritingStep.SchemaHandler;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.values.storable.Value;

/**
 * Reads the nodes of a single {@link NodeIdRange} range: reads the range's CSV rows and hands off the nodes details
 * to the provided {@link NodeHandler}. This handler can then be used to apply the changes seen to the store.
 * <br>
 * Any runtime failure is captured into the shared {@link ImportError} rather than thrown.
 */
class NodeReadingTask {
    private final ImportFilesDataManager filesDataManager;
    private final NodeIdRange nodeIdRange;
    private final Charset encoding;
    private final Map<Path, Header> headersByPath;
    private final Configuration csvConfiguration;
    private final ImmutableIntObjectMap<NumberedFile> fileByFileId;
    private final BatchingTokens labelTokens;
    private final BatchingTokens propertyKeyTokens;
    private final IdType idType;
    private final Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels;
    private final boolean delimitIds;
    private final IdMapper idMapper;

    private final ImportError errors;
    private final CursorContextFactory contextFactory;

    NodeReadingTask(
            ImportFilesDataManager filesDataManager,
            NodeIdRange nodeIdRange,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfiguration,
            BatchingTokens labelTokens,
            BatchingTokens propertyKeyTokens,
            IdType idType,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
            boolean delimitIds,
            IdMapper idMapper,
            ImportError errors,
            CursorContextFactory contextFactory) {
        this.filesDataManager = filesDataManager;
        this.nodeIdRange = nodeIdRange;
        this.encoding = encoding;
        this.headersByPath = headersByPath;
        this.csvConfiguration = csvConfiguration;
        this.nodeFileGroupsByAdditionalLabels = nodeFileGroupsByAdditionalLabels;
        this.fileByFileId = numberedFiles(nodeFileGroupsByAdditionalLabels);
        this.labelTokens = labelTokens;
        this.propertyKeyTokens = propertyKeyTokens;
        this.idType = idType;
        this.delimitIds = delimitIds;
        this.idMapper = idMapper;
        this.errors = errors;
        this.contextFactory = contextFactory;
    }

    ImmutableLongSet checkNodeConstraints(int rangeIdx, SchemaHandler schemaHandler, Collector badCollector)
            throws IOException {
        var invalidIDs = execute("NodeValidationTask-", rangeIdx, badCollector, cursorContext -> {
            var range = nodeIdRange.range(rangeIdx);
            return new NodeValidatingRowVisitor(
                    schemaHandler,
                    range.fromInclusive(),
                    range.toExclusive(),
                    labelTokens.newClient(),
                    propertyKeyTokens.newClient(),
                    idMapper,
                    cursorContext);
        });
        return invalidIDs == null ? LongSets.immutable.empty() : invalidIDs;
    }

    void read(int rangeIdx, NodeHandler nodeHandler, Collector badCollector, ImmutableLongSet invalidNodeIds)
            throws IOException {
        execute("NodeReadingTask-", rangeIdx, badCollector, cursorContext -> {
            var range = nodeIdRange.range(rangeIdx);
            return new NodeReadingRowVisitor(
                    nodeHandler,
                    range.fromInclusive(),
                    range.toExclusive(),
                    invalidNodeIds,
                    labelTokens.newClient(),
                    propertyKeyTokens.newClient(),
                    idMapper,
                    cursorContext);
        });
    }

    private <T> T execute(
            String contextPrefix,
            int rangeIdx,
            Collector badCollector,
            Function<CursorContext, AbstractNodeRowVisitor<T>> visitorFactory)
            throws IOException {
        try (var cursorContext = contextFactory.create(contextPrefix + rangeIdx);
                var visitor = visitorFactory.apply(cursorContext)) {
            // Each marker is read to end of file or until the visitor has emitted this range's node count, whichever
            // comes first (see NodeWritingRowVisitor#isDoneWithRange). A range owns the tail of its first file and all
            // of any intermediate files; only its last file ends mid-file, exactly where the range's id slots run out.
            for (var nodeMarker : readMarkers(rangeIdx)) {
                CsvNodePropertyColumnReader.create(
                                filesDataManager.fileSystem(),
                                delimitIds,
                                encoding,
                                headersByPath,
                                nodeFileGroupsByAdditionalLabels,
                                csvConfiguration,
                                idType,
                                badCollector,
                                // The id-mapping pass has already reported errors w.r.t ID columns.
                                // Reporting those again here would double both the report entries and the count
                                // against the bad tolerance.
                                CollectorScope.PROPERTIES_ONLY)
                        .processFromNodeMarker(
                                fileByFileId.get(nodeMarker.fileId()), nodeMarker, visitor, visitor::isDoneWithRange);
            }

            return visitor.completionObject();
        } catch (RuntimeException e) {
            errors.error(e);
            return null;
        }
    }

    private List<NodeMarker> readMarkers(int rangeIx) throws IOException {
        List<NodeMarker> markers = new ArrayList<>();
        Path rangePath = filesDataManager.nodeMarker(rangeIx);
        if (filesDataManager.fileSystem().fileExists(rangePath)) {
            try (DataInputStream in =
                    new DataInputStream(filesDataManager.fileSystem().openAsInputStream(rangePath))) {
                NodeMarker read;
                while ((read = NodeMarker.read(in)) != null) {
                    markers.add(read);
                }
            } catch (EOFException eof) {
                // If the file ends with a node marker, we'll hit EOF after reading it.
                // Usually there will be relationship records after the last node marker.
                // If there aren't, it is still correct to stop here.
            }
        }
        return markers;
    }

    interface NodeHandler {
        /**
         * Handles the data for a row and applies it to a store
         *
         * @param id         the internal node ID
         * @param labels     the labels for that node
         * @param properties the properties for that node
         * @throws IOException if unable to process the node
         */
        void onNode(long id, IntSet labels, List<StorageProperty> properties) throws IOException;

        /**
         *
         * @param nodeId the invalid node, i.e. failed previous constraint checks
         */
        void onInValidNode(long nodeId);
    }

    private abstract static class AbstractNodeRowVisitor<T> implements Closeable, RowVisitor {
        private final LinkedHashSet<String> rawInputLabels = new LinkedHashSet<>();
        protected final List<StorageProperty> propertyTokenValuePairs = new ArrayList<>();
        protected final MutableIntSet labelTokenIds = IntSets.mutable.empty();

        private final Client labelTokenClient;
        protected final Client propertyKeyTokenClient;
        private final CursorContext cursorContext;
        private final LongPredicate isDuplicate;
        private final Getter idMapperGetter;
        // Exclusive upper bound of this range's internal ids.
        private final long rangeToExclusive;

        private long currentInternalNodeId;
        // The internal node id the id-mapper reports for the current row; used only for the endOfRow assertion.
        private long currentInternalNodeIdFromIdMapper;
        // The external input id of the row currently being read.
        protected Object inputId;
        // Whether the row currently being read owns an internal-id slot. Both mapped and anonymous rows do; bad-id
        // rows abort before their id is visited and never received a slot during id mapping, so they must not advance
        // row.
        private boolean ownsIdSlot;

        protected AbstractNodeRowVisitor(
                long startNodeIdForRange,
                long endNodeIdExclusiveForRange,
                Client labelTokenClient,
                Client propertyKeyTokenClient,
                IdMapper idMapper,
                CursorContext cursorContext) {
            this.labelTokenClient = labelTokenClient;
            this.propertyKeyTokenClient = propertyKeyTokenClient;
            // The getter feeds only the per-row currentInternalNodeIdFromIdMapper invariant checked in endOfRow, so
            // it's allocated solely when assertions are enabled; in production it stays null and is never used.
            Getter getter = null;
            //noinspection AssertWithSideEffects
            assert (getter = idMapper.newGetter()) != null;
            idMapperGetter = getter;
            isDuplicate = idMapper.leftOverDuplicateNodesIdsPredicate() == null
                    ? ignored -> false
                    : idMapper.leftOverDuplicateNodesIdsPredicate();
            this.currentInternalNodeId = startNodeIdForRange;
            this.rangeToExclusive = endNodeIdExclusiveForRange;
            this.cursorContext = cursorContext;
        }

        abstract T completionObject();

        protected abstract void onRow(long nodeId, String source, long lineNumber) throws IOException;

        boolean isDoneWithRange() {
            return currentInternalNodeId >= rangeToExclusive;
        }

        @Override
        public int[] propertyIdsForHeaderEntries(Entry[] entries) {
            var propertyIds = new int[entries.length];
            for (var i = 0; i < entries.length; i++) {
                var entry = entries[i];
                if (CsvNodePropertyColumnReader.isPropertyEntry(entry)) {
                    propertyIds[i] = propertyKeyTokenClient.getOrCreateId(entry.name());
                } else {
                    propertyIds[i] = NO_TOKEN;
                }
            }
            return propertyIds;
        }

        @Override
        public void endOfRow(String source, long lineNumber) throws IOException {
            // Reaching endOfRow means every column parsed, so this row owns an id slot.
            if (!isDuplicate.test(currentInternalNodeId)) {
                rawInputLabels.forEach(label -> labelTokenIds.add(labelTokenClient.getOrCreateId(label)));

                onRow(currentInternalNodeId, source, lineNumber);

                // Assert that we are consistent between our row counting bookkeeping and the idMapper, if this does
                // not hold when running with -ea then something is broken

                // (Note: does not hold when running without -ea,
                // because the bookkeeping param is always zero then)
                // Anonymous rows have no id-mapper entry, so there is nothing to cross-check them against.
                assert inputId == null || currentInternalNodeIdFromIdMapper == currentInternalNodeId
                        : "expected internal node id " + currentInternalNodeId + " to be equal to "
                                + currentInternalNodeIdFromIdMapper;
            }
            finishRow();
        }

        @Override
        public void abortRow() {
            // CsvPropertyColumnReader has already reported the parse failure to the bad collector.
            // Discard the partially-accumulated row state so the next row starts clean.
            finishRow();
        }

        private void finishRow() {
            rawInputLabels.clear();
            labelTokenIds.clear();
            propertyTokenValuePairs.clear();
            inputId = null;

            // Only good-id rows consumed an internal-id slot during id mapping; advancing row for an
            // bad-id row would drift it ahead of the id-mapper indices, corrupting duplicate detection
            // and node ids (and eventually indexing the duplicate tracker out of bounds).
            if (ownsIdSlot) {
                currentInternalNodeId++;
            }
            ownsIdSlot = false;
        }

        @Override
        public void visitLabels(String[] labels) {
            rawInputLabels.addAll(Arrays.asList(labels));
        }

        @Override
        public void visitProperty(int propertyId, Value value) {
            propertyTokenValuePairs.add(new PropertyKeyValue(propertyId, value));
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(cursorContext, idMapperGetter);
        }

        @SuppressWarnings("AssertWithSideEffects")
        @Override
        public void visit(String id, Group group) {
            this.ownsIdSlot = true;
            this.inputId = id;
            assert captureInternalNodeId(id, group);
        }

        @Override
        public void visitAnonymousNode(Group group) {
            // An anonymous node owns a slot but has no id-mapper entry to capture.
            this.ownsIdSlot = true;
            this.inputId = null;
        }

        @SuppressWarnings("AssertWithSideEffects")
        @Override
        public void visit(long id, Group group) {
            this.ownsIdSlot = true;
            this.inputId = id;
            assert captureInternalNodeId(id, group);
        }

        // Only invoked when assertions are enabled; records the id-mapper result for the endOfRow invariant check.
        private boolean captureInternalNodeId(Object id, Group group) {
            this.currentInternalNodeIdFromIdMapper = idMapperGetter.get(id, group);
            return true;
        }
    }

    private static class NodeValidatingRowVisitor extends AbstractNodeRowVisitor<ImmutableLongSet> {

        private final MutableLongSet invalidNodes = LongSets.mutable.empty();

        private final SchemaHandler schemaHandler;

        private NodeValidatingRowVisitor(
                SchemaHandler schemaHandler,
                long startNodeIdForRange,
                long endNodeIdExclusiveForRange,
                Client labelTokenClient,
                Client propertyKeyTokenClient,
                IdMapper idMapper,
                CursorContext cursorContext) {
            super(
                    startNodeIdForRange,
                    endNodeIdExclusiveForRange,
                    labelTokenClient,
                    propertyKeyTokenClient,
                    idMapper,
                    cursorContext);
            this.schemaHandler = schemaHandler;
        }

        @Override
        ImmutableLongSet completionObject() {
            return invalidNodes.toImmutable();
        }

        @Override
        protected void onRow(long nodeId, String source, long lineNumber) {
            if (!schemaHandler.checkNodeConstraints(
                    nodeId,
                    labelTokenIds,
                    propertyTokenValuePairs,
                    inputId,
                    source,
                    lineNumber,
                    propertyKeyTokenClient::getName)) {
                invalidNodes.add(nodeId);
            }
        }
    }

    private static class NodeReadingRowVisitor extends AbstractNodeRowVisitor<Void> {

        private final NodeHandler nodeHandler;

        private final ImmutableLongSet nodesToSkip;

        private NodeReadingRowVisitor(
                NodeHandler nodeHandler,
                long startNodeIdForRange,
                long endNodeIdExclusiveForRange,
                ImmutableLongSet nodesToSkip,
                Client labelTokenClient,
                Client propertyKeyTokenClient,
                IdMapper idMapper,
                CursorContext cursorContext) {
            super(
                    startNodeIdForRange,
                    endNodeIdExclusiveForRange,
                    labelTokenClient,
                    propertyKeyTokenClient,
                    idMapper,
                    cursorContext);
            this.nodeHandler = nodeHandler;
            this.nodesToSkip = nodesToSkip;
        }

        @Override
        Void completionObject() {
            return null;
        }

        @Override
        protected void onRow(long nodeId, String source, long lineNumber) throws IOException {
            if (nodesToSkip.contains(nodeId)) {
                nodeHandler.onInValidNode(nodeId);
            } else {
                nodeHandler.onNode(nodeId, labelTokenIds, propertyTokenValuePairs);
            }
        }
    }

    private static ImmutableIntObjectMap<NumberedFile> numberedFiles(
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels) {
        // Flatten the file groups into a fileId -> NumberedFile lookup; the additional-labels keys are irrelevant here.
        MutableIntObjectMap<NumberedFile> fileByFileId = IntObjectMaps.mutable.empty();
        for (List<FileGroup> fileGroups : nodeFileGroupsByAdditionalLabels.values()) {
            for (FileGroup fileGroup : fileGroups) {
                for (NumberedFile file : fileGroup.files()) {
                    fileByFileId.put(file.globalId(), file);
                }
            }
        }

        return fileByFileId.toImmutable();
    }
}
