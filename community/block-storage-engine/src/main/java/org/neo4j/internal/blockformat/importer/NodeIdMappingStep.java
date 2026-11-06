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

import static org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.instantiatePageCache;
import static org.neo4j.io.ByteUnit.mebiBytes;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.ReadableGroups;
import org.neo4j.configuration.Config;
import org.neo4j.internal.batchimport.cache.NumberArrayFactories;
import org.neo4j.internal.batchimport.cache.NumberArrayFactory;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper.Setter;
import org.neo4j.internal.batchimport.cache.idmapping.IdMappers;
import org.neo4j.internal.batchimport.cache.idmapping.cuckoo.KeyCollisionException;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.BatchNodeInputs.Writer;
import org.neo4j.internal.blockformat.importer.CsvIdColumnReader.IdVisitor;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory.IndicatorListener;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.JobScheduler;

/**
 * First step of the resumable import logic. Reads all node files and creates an IdMapper.
 * An instance of this class is expected to be used only once. After instantiating, call {@link #doIdMapping(IndicatorListener)}
 * to perform the id mapping and get the resulting IdMapper.
 */
public class NodeIdMappingStep implements AutoCloseable {

    private final ImportFilesDataManager filesDataManager;
    private final Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels;
    private final Collector badCollector;
    private final ProgressMonitorFactory progressFactory;
    private final CsvIdColumnReader columnReader;
    private final PageCache pageCache;
    private final IdMapper idMapper;
    private final BatchNodeInputs batchNodeInputs;
    private final NumberArrayFactory numberArrayFactory;
    private final long estimatedNodeCount;
    private final ResumableStateAccessor resumableStateAccessor;
    private final DetailedProgressReportBase detailedProgressReport;
    private final boolean idMappingAlreadyCheckpointed;

    public NodeIdMappingStep(
            ImportFilesDataManager filesDataManager,
            JobScheduler jobScheduler,
            Config dbConfig,
            PageCacheTracer pageCacheTracer,
            Configuration importConfiguration,
            LogService logService,
            MemoryTracker memoryTracker,
            org.neo4j.csv.reader.Configuration csvConfiguration,
            Charset encoding,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
            Map<Path, Header> headersByPath,
            boolean delimitIds,
            IdType idType,
            Estimates estimates,
            ReadableGroups groups,
            Collector badCollector,
            ProgressMonitorFactory progressFactory,
            long rangeSize,
            ResumableStateAccessor resumableStateAccessor,
            DetailedProgressReportBase detailedProgressReport)
            throws IOException {
        ResumableImportCheckpoint.Resumer resumer = ResumableImportCheckpoint.resumer(resumableStateAccessor);
        ResumableImportCheckpoint.Step lastCompletedStep = resumer.getLastCompletedStep();
        resumer.resume(badCollector, detailedProgressReport);
        this.idMappingAlreadyCheckpointed =
                ResumableImportCheckpoint.Step.NODE_ID_MAPPING.isCompletedBy(lastCompletedStep);
        this.badCollector = idMappingAlreadyCheckpointed ? Collector.EMPTY : badCollector;

        this.nodeFileGroupsByAdditionalLabels = nodeFileGroupsByAdditionalLabels;
        this.progressFactory = progressFactory;
        this.filesDataManager = filesDataManager;
        this.estimatedNodeCount = estimates.numberOfNodes();
        this.resumableStateAccessor = resumableStateAccessor;
        this.detailedProgressReport = detailedProgressReport;

        this.columnReader = CsvIdColumnReader.create(
                filesDataManager.fileSystem(),
                delimitIds,
                encoding,
                headersByPath,
                csvConfiguration,
                idType,
                this.badCollector,
                rangeSize);

        // 100 MiB is just for BatchNodeInputs. Hopefully enough.
        this.pageCache = instantiatePageCache(
                mebiBytes(100), memoryTracker, pageCacheTracer, dbConfig, filesDataManager.fileSystem(), jobScheduler);
        this.numberArrayFactory = NumberArrayFactories.auto(
                filesDataManager.fileSystem(),
                filesDataManager.baseDirectory(),
                logService.getInternalLogProvider().getLog(getClass()));

        this.batchNodeInputs = new BatchNodeInputs(
                pageCache,
                filesDataManager.nodeToInput(),
                filesDataManager.nodeInputStrings(),
                Stores.openOptions(dbConfig, pageCache));
        this.idMapper = IdMappers.idMapper(
                idType,
                numberArrayFactory,
                groups,
                importConfiguration.strictNodeCheck(),
                memoryTracker,
                estimatedNodeCount,
                batchNodeInputs);
    }

    /**
     * The result of {@link #doIdMapping}: the prepared {@link IdMapper} and the node high id. The high id is the
     * number of node id slots allocated.
     */
    public record IdMappingResult(IdMapper idMapper, long highId) implements AutoCloseable {
        @Override
        public void close() {
            idMapper.close();
        }
    }

    /**
     * Processes all node files and creates an IdMapper. The resulting {@link IdMappingResult} owns the IdMapper, and
     * it is the responsibility of the caller to close it when done. The returned ID mapper is already prepared
     * ({@link IdMapper#prepare} is already called on it), so it is ready to be used for lookups.
     * IDs are assigned consecutively starting from 0.
     */
    public IdMappingResult doIdMapping(IndicatorListener indicatorListener) throws IOException {
        detailedProgressReport.nodeIdMappingTimer().start();
        try {
            long highId;
            try (ProgressListener progressListener = progressFactory.singlePartSingleThreaded(
                            "Node ID mapping", estimatedNodeCount, indicatorListener);
                    IdMapper.Setter idMapperSetter = idMapper.newSetter(0);
                    BatchNodeInputs.Writer batchNodeInputsWriter = batchNodeInputs.newWriter();
                    IdMappingIdVisitor visitor =
                            new IdMappingIdVisitor(idMapperSetter, batchNodeInputsWriter, progressListener)) {
                for (Map.Entry<Set<String>, List<FileGroup>> entry : nodeFileGroupsByAdditionalLabels.entrySet()) {
                    List<FileGroup> listOfFileGroups = entry.getValue();
                    for (FileGroup fileGroup : listOfFileGroups) {
                        columnReader.processFileGroup(fileGroup, visitor);
                    }
                }
                highId = visitor.highId();
            }

            // We don't support incremental import, thus there cannot be any other violating nodes.
            LongSet otherViolatingNodes = LongSets.immutable.empty();
            idMapper.prepare(batchNodeInputs, badCollector, progressFactory, otherViolatingNodes);

            // End the timer before the checkpoint so that the checkpoint holds the final duration
            detailedProgressReport.nodeIdMappingTimer().end();
            if (!idMappingAlreadyCheckpointed) {
                ResumableImportCheckpoint.checkpoint(
                        ResumableImportCheckpoint.Step.NODE_ID_MAPPING,
                        resumableStateAccessor,
                        badCollector,
                        detailedProgressReport);
            }

            return new IdMappingResult(idMapper, highId);
        } catch (RuntimeException e) {
            // The id mapper is not closed in the close method, as it is returned to the caller, but if an exception
            // occurs, we need to close it here.
            IOUtils.closeAllSuppressingInto(e, List.of(idMapper));
            // unreachable
            return null;
        }
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(batchNodeInputs, numberArrayFactory, pageCache);
    }

    private static final class Range implements AutoCloseable {

        private final DataOutputStream dataOutputStream;

        Range(FileSystemAbstraction fs, Path path) throws IOException {
            this.dataOutputStream = new DataOutputStream(fs.openAsOutputStream(path, false));
        }

        void write(int fileId, long byteOffsetOfFileChunk, int separatorsToSkip, long lineNumber) throws IOException {
            new RelationshipsToImportLater.NodeMarker(fileId, byteOffsetOfFileChunk, separatorsToSkip, lineNumber)
                    .write(dataOutputStream);
        }

        @Override
        public void close() throws IOException {
            dataOutputStream.close();
        }
    }

    private class IdMappingIdVisitor implements IdVisitor, AutoCloseable {
        private final Setter idMapperSetter;
        private final Writer batchNodeInputsWriter;
        private final ProgressListener progress;
        private long nextInternalId = 0;

        // The marker file for the range currently being read. Ranges are visited in strictly increasing index order,
        // so once the next range starts the previous file is closed and never reopened.
        private int currentRangeIndex = -1;
        private Range currentRangeMarkers;

        public IdMappingIdVisitor(Setter idMapperSetter, Writer batchNodeInputsWriter, ProgressListener progress) {
            this.idMapperSetter = idMapperSetter;
            this.batchNodeInputsWriter = batchNodeInputsWriter;
            this.progress = progress;
        }

        long highId() {
            return nextInternalId;
        }

        @Override
        public long visit(String id, Group group, Path file, long lineNumber) throws IOException {
            try {
                idMapperSetter.put(id, nextInternalId, group);
                batchNodeInputsWriter.write(id, nextInternalId);
                progress.add(1);
                return nextInternalId++;
            } catch (KeyCollisionException e) {
                badCollector.collectDuplicateNode(id, nextInternalId, group, file.toString(), lineNumber);
                return -1;
            }
        }

        @Override
        public long visit(long id, Group group, Path file, long lineNumber) throws IOException {
            try {
                idMapperSetter.put(id, nextInternalId, group);
                batchNodeInputsWriter.write(id, nextInternalId);
                progress.add(1);
                return nextInternalId++;
            } catch (KeyCollisionException e) {
                badCollector.collectDuplicateNode(id, nextInternalId, group, file.toString(), lineNumber);
                return -1;
            }
        }

        @Override
        public long visitAnonymousNode() {
            // Reserve a slot without adding a key: the anonymous node has no external id to map or to look up later.
            progress.add(1);
            return nextInternalId++;
        }

        @Override
        public void visitNodeRange(
                int nodeRangeIndex, int fileId, long byteOffsetOfFileChunk, int separatorsToSkip, long lineNumber)
                throws IOException {
            // We skip writing the node range markers again if the id mapping step has already been done previously
            if (!idMappingAlreadyCheckpointed) {
                if (nodeRangeIndex != currentRangeIndex) {
                    IOUtils.closeAll(currentRangeMarkers);
                    currentRangeMarkers =
                            new Range(filesDataManager.fileSystem(), filesDataManager.nodeMarker(nodeRangeIndex));
                    currentRangeIndex = nodeRangeIndex;
                }
                currentRangeMarkers.write(fileId, byteOffsetOfFileChunk, separatorsToSkip, lineNumber);
            }
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(currentRangeMarkers);
        }
    }
}
