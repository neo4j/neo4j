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

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.internal.blockformat.importer.RelationshipsToImportLater.NodeMarker;
import org.neo4j.internal.blockformat.importer.exceptions.RowProcessingException;
import org.neo4j.io.fs.FileSystemAbstraction;

/**
 * Base of the {@link CsvNodeAllColumnsReader} implementations: adds the external node id and label visits on top of
 * the property visits performed by {@link AbstractCsvPropertyColumnReader}. Subclasses supply the
 * {@link IdColumnsParser} of their id type.
 */
public abstract class CsvNodePropertyColumnReader
        extends AbstractCsvPropertyColumnReader<CsvNodeAllColumnsReader.RowVisitor, NodeIdColumns>
        implements CsvNodeAllColumnsReader {
    private final Map<FileGroup.NumberedFile, Set<String>> additionalLabelsByNumberedFile;

    CsvNodePropertyColumnReader(
            FileSystemAbstraction fs,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Map<Set<String>, List<FileGroup>> nodeFileGroupByAdditionalLabels,
            Configuration csvConfig,
            CollectorFactory collectorFactory) {
        super(fs, encoding, headersByPath, csvConfig, collectorFactory);

        additionalLabelsByNumberedFile = new HashMap<>();
        for (Map.Entry<Set<String>, List<FileGroup>> setEntry : nodeFileGroupByAdditionalLabels.entrySet()) {
            Set<String> labels = setEntry.getKey();
            setEntry.getValue().forEach(fileGroup -> {
                for (FileGroup.NumberedFile file : fileGroup.files()) {
                    additionalLabelsByNumberedFile.putIfAbsent(file, new HashSet<>());
                    additionalLabelsByNumberedFile.get(file).addAll(labels);
                }
            });
        }
    }

    @Override
    final NodeIdColumns extractIdColumns(Header.Entry[] headerEntries) {
        return NodeIdColumns.of(headerEntries);
    }

    /**
     * Whether a node header entry contributes a property: a named property or id column. Unnamed id columns carry the
     * node's external id only, and label columns are not properties. Shared by the reading task and the sampling
     * visitor so the two cannot disagree.
     */
    static boolean isPropertyEntry(Header.Entry entry) {
        return (entry.type() == Type.PROPERTY || entry.type() == Type.ID) && entry.name() != null;
    }

    @Override
    protected final AbstractCsvColumnReader<CsvNodeAllColumnsReader.RowVisitor, NodeIdColumns>.AbstractFileProcessor
            createFileProcessor(NumberedFile file, CsvNodeAllColumnsReader.RowVisitor visitor) {
        return new NodeFileProcessor(file, visitor, null, new ReadToEndOfFile());
    }

    /**
     * Reads {@code file} starting at {@code nodeMarker} until {@code shouldStop} returns {@code true} (checked before
     * each row) or end of file is reached.
     *
     * @param file the file to read from.
     * @param nodeMarker the position to start reading from.
     * @param visitor the visitor to receive callbacks for each column and row.
     * @param shouldStop consulted before each row; reading stops when it returns {@code true}.
     */
    @Override
    public void processFromNodeMarker(
            FileGroup.NumberedFile file,
            RelationshipsToImportLater.NodeMarker nodeMarker,
            CsvNodeAllColumnsReader.RowVisitor visitor,
            BooleanSupplier shouldStop)
            throws IOException {
        assert nodeMarker.fileId() == file.globalId() : "Node marker file ID must match the file being read";
        new NodeFileProcessor(file, visitor, nodeMarker, position -> shouldStop.getAsBoolean()).process(false);
    }

    @Override
    protected final AbstractCsvColumnReader<CsvNodeAllColumnsReader.RowVisitor, NodeIdColumns>.AbstractFileProcessor
            createSamplingFileProcessor(NumberedFile file, CsvNodeAllColumnsReader.RowVisitor visitor) {
        return new NodeFileProcessor(file, visitor, null, new SamplerStopper());
    }

    /**
     * An {@link AllColumnsFileProcessor} that can be positioned at a {@link RelationshipsToImportLater.NodeMarker}.
     * When {@code nodeMarker} is {@code null} the processor reads the whole file from the start; otherwise it resumes
     * at the marker. Reading runs until end of file or until the stopping strategy says to stop.
     */
    private class NodeFileProcessor extends AllColumnsFileProcessor {
        private final RelationshipsToImportLater.NodeMarker nodeMarker;

        private final String[] additionalLabels;
        private final IdColumnsParser idParser;
        // A file with no id columns at all: every row is an anonymous node.
        private final boolean anonymousRows;
        /**
         * @param nodeMarker the nodeMarker to start reading at or {@code null} to start at the beginning of the file.
         * @param stoppingStrategy consulted before each row; reading stops when it returns {@code true}.
         */
        private NodeFileProcessor(
                NumberedFile file,
                CsvNodeAllColumnsReader.RowVisitor rowVisitor,
                NodeMarker nodeMarker,
                StoppingStrategy stoppingStrategy) {
            super(file, rowVisitor, Set.of(Type.ID), stoppingStrategy);
            this.nodeMarker = nodeMarker;
            Set<String> labels = additionalLabelsByNumberedFile.get(file);
            this.additionalLabels = labels != null ? labels.toArray(new String[0]) : null;
            this.anonymousRows = idColumns.allIndexes().isEmpty();
            this.idParser = createIdParser(idColumns, headerEntries, new IdColumnsParser.IdSink() {
                @Override
                public void acceptString(String id) {
                    rowVisitor.visit(id, idColumns.group());
                }

                @Override
                public void acceptLong(long id) {
                    rowVisitor.visit(id, idColumns.group());
                }

                @Override
                public void acceptNone() {
                    rowVisitor.visitAnonymousNode(idColumns.group());
                }
            });
        }

        @Override
        protected void processColumnValue(int column, Object value) throws IOException, RowProcessingException {
            switch (headerEntries[column].type()) {
                case ID -> {
                    idParser.offer(column, value);
                    if (value != null) {
                        // A named id column doubles as a property
                        processProperty(column, value);
                    }
                }
                case PROPERTY -> {
                    if (value != null) {
                        processProperty(column, value);
                    }
                }
                case LABEL -> {
                    if (value != null) {
                        // Type.LABEL columns are always created with the stringArray extractor (see DataFactories), so
                        // the
                        // value here is always a String[] or null (indicating no labels). Anything else means a parsing
                        // bug.
                        if (value instanceof String[] labels) {
                            rowVisitor.visitLabels(labels);
                        } else {
                            throw new IllegalStateException("Unexpected non-string array value of LABELS field");
                        }
                    }
                }
                case IGNORE -> {}
                default -> throw new IllegalStateException("Unexpected column type: " + headerEntries[column].type());
            }
        }

        @Override
        protected void onIdColumnsProcessed() throws IOException, RowProcessingException {
            idParser.finishRow();
        }

        @Override
        protected void onRowAbort() {
            idParser.clear();
        }

        @Override
        protected void onEndOfRow() {
            if (additionalLabels != null) {
                rowVisitor.visitLabels(additionalLabels);
            }
        }

        @Override
        protected long startByteOffset() {
            if (nodeMarker == null) {
                return super.startByteOffset();
            } else {
                return nodeMarker.byteOffsetOfFileChunk();
            }
        }

        @Override
        protected void onFirstChunkRead(boolean firstLineIsHeader) {
            if (nodeMarker == null) {
                super.onFirstChunkRead(firstLineIsHeader);
            } else {
                offsetCursor = nodeMarker.separatorsToSkip();
                lineNumber = nodeMarker.lineNumber();
            }
        }
    }
    /**
     * Returns a reader matching {@code idType}. {@link IdType#ACTUAL} is treated as {@link IdType#INTEGER}.
     */
    public static CsvNodePropertyColumnReader create(
            FileSystemAbstraction fs,
            boolean delimitIds,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Map<Set<String>, List<FileGroup>> nodeFileGroupByAdditionalLabels,
            Configuration csvConfig,
            IdType idType,
            Collector collector) {
        return create(
                fs,
                delimitIds,
                encoding,
                headersByPath,
                nodeFileGroupByAdditionalLabels,
                csvConfig,
                idType,
                collector,
                CollectorScope.ANY);
    }

    /**
     * As {@link #create} above, but reporting problems found in an id column, or in the row's column count, to
     * {@link Collector#EMPTY} instead of {@code collector}, when {@code scope} is
     * {@link CollectorScope#PROPERTIES_ONLY}.
     */
    public static CsvNodePropertyColumnReader create(
            FileSystemAbstraction fs,
            boolean delimitIds,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Map<Set<String>, List<FileGroup>> nodeFileGroupByAdditionalLabels,
            Configuration csvConfig,
            IdType idType,
            Collector collector,
            CollectorScope scope) {
        CollectorFactory collectorFactory = CollectorFactory.of(collector, scope);
        return switch (idType) {
            case STRING ->
                new StringIdCsvNodePropertyColumnReader(
                        fs,
                        delimitIds,
                        encoding,
                        headersByPath,
                        nodeFileGroupByAdditionalLabels,
                        csvConfig,
                        collectorFactory);
            case INTEGER, ACTUAL ->
                new IntegerIdCsvNodePropertyColumnReader(
                        fs, encoding, headersByPath, nodeFileGroupByAdditionalLabels, csvConfig, collectorFactory);
            case null -> throw new IllegalStateException("IdType must not be null");
        };
    }
}
