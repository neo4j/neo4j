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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.internal.blockformat.importer.exceptions.MissingRelationshipTypeException;
import org.neo4j.internal.blockformat.importer.exceptions.RelationshipMissingNodeIdException;
import org.neo4j.internal.blockformat.importer.exceptions.RowProcessingException;
import org.neo4j.io.fs.FileSystemAbstraction;

/**
 * Base of the {@link CsvRelationshipAllColumnsReader} implementations: adds the start id, end id and relationship
 * type visits on top of the property visits performed by {@link AbstractCsvPropertyColumnReader}. Subclasses supply
 * the {@link IdColumnsParser} of their id type; each node gets its own, so the nodes can be composite and
 * belong to different groups.
 */
public abstract class CsvRelationshipPropertyColumnReader
        extends AbstractCsvPropertyColumnReader<CsvRelationshipAllColumnsReader.RowVisitor, RelationshipIdColumns>
        implements CsvRelationshipAllColumnsReader {

    private final Map<NumberedFile, String> defaultTypeByNumberedFile;

    CsvRelationshipPropertyColumnReader(
            FileSystemAbstraction fs,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            Collector collector,
            Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType) {
        super(fs, encoding, headersByPath, csvConfig, CollectorFactory.of(collector, CollectorScope.ANY));
        defaultTypeByNumberedFile = new HashMap<>();
        for (Map.Entry<String, List<FileGroup>> entry : relationshipFileGroupsByDefaultType.entrySet()) {
            String defaultType = entry.getKey();
            for (FileGroup fileGroup : entry.getValue()) {
                for (NumberedFile file : fileGroup.files()) {
                    if (defaultTypeByNumberedFile.containsKey(file)
                            && !Objects.equals(defaultTypeByNumberedFile.get(file), defaultType)) {
                        throw new IllegalStateException(
                                "Conflicting default relationship types for file " + file.path());
                    }
                    defaultTypeByNumberedFile.putIfAbsent(file, defaultType);
                }
            }
        }
    }

    /**
     * Returns a reader matching {@code idType}. {@link IdType#ACTUAL} is treated as {@link IdType#INTEGER}.
     * {@code delimitIds} must match the flag the node readers were created with, so composite node ids assemble
     * into the same keys the id-mapping pass produced.
     */
    public static CsvRelationshipPropertyColumnReader create(
            FileSystemAbstraction fs,
            boolean delimitIds,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            IdType idType,
            Collector collector,
            Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType) {
        return switch (idType) {
            case STRING ->
                new StringIdCsvRelationshipPropertyColumnReader(
                        fs,
                        delimitIds,
                        encoding,
                        headersByPath,
                        csvConfig,
                        collector,
                        relationshipFileGroupsByDefaultType);
            case INTEGER, ACTUAL ->
                new IntegerIdCsvRelationshipPropertyColumnReader(
                        fs, encoding, headersByPath, csvConfig, collector, relationshipFileGroupsByDefaultType);
            case null -> throw new IllegalStateException("IdType must not be null");
        };
    }

    @Override
    final RelationshipIdColumns extractIdColumns(Header.Entry[] headerEntries) {
        return RelationshipIdColumns.of(headerEntries);
    }

    @Override
    protected final AbstractCsvColumnReader<CsvRelationshipAllColumnsReader.RowVisitor, RelationshipIdColumns>
                    .AbstractFileProcessor
            createFileProcessor(NumberedFile file, CsvRelationshipAllColumnsReader.RowVisitor visitor) {
        return new RelationshipFileProcessor(file, visitor, new ReadToEndOfFile());
    }

    @Override
    protected final AbstractCsvColumnReader<CsvRelationshipAllColumnsReader.RowVisitor, RelationshipIdColumns>
                    .AbstractFileProcessor
            createSamplingFileProcessor(NumberedFile file, CsvRelationshipAllColumnsReader.RowVisitor visitor) {
        return new RelationshipFileProcessor(file, visitor, new SamplerStopper());
    }

    private class RelationshipFileProcessor extends AllColumnsFileProcessor {
        private final IdColumnsParser startIdParser;
        private final IdColumnsParser endIdParser;
        private final String defaultRelationshipType;

        private RelationshipFileProcessor(
                NumberedFile file,
                CsvRelationshipAllColumnsReader.RowVisitor rowVisitor,
                StoppingStrategy stoppingStrategy) {
            super(file, rowVisitor, Set.of(Type.START_ID, Type.END_ID), stoppingStrategy);
            this.defaultRelationshipType = defaultTypeByNumberedFile.get(file);
            this.startIdParser = createIdParser(idColumns.start(), headerEntries, new NodeSink() {
                @Override
                public void acceptString(String id) {
                    rowVisitor.visitStartId(id, idColumns.start().group());
                }

                @Override
                public void acceptLong(long id) {
                    rowVisitor.visitStartId(id, idColumns.start().group());
                }
            });
            this.endIdParser = createIdParser(idColumns.end(), headerEntries, new NodeSink() {
                @Override
                public void acceptString(String id) {
                    rowVisitor.visitEndId(id, idColumns.end().group());
                }

                @Override
                public void acceptLong(long id) {
                    rowVisitor.visitEndId(id, idColumns.end().group());
                }
            });
        }

        /**
         * Sink for one node. Unlike nodes, relationships cannot be anonymous, so a row whose node id columns
         * are all empty is a bad entry: it is collected as an invalid id and the row is aborted.
         */
        private abstract class NodeSink implements IdColumnsParser.IdSink {
            @Override
            public final void acceptNone() throws RelationshipMissingNodeIdException {
                badCollector.collectInvalidID(file.path().toString(), lineNumber, "", idColumns.entityType());
                throw new RelationshipMissingNodeIdException("Relationship row without a start or end id");
            }
        }

        @Override
        protected void processColumnValue(int column, Object value) throws IOException, RowProcessingException {
            switch (headerEntries[column].type()) {
                case START_ID -> startIdParser.offer(column, value);
                case END_ID -> endIdParser.offer(column, value);
                case TYPE -> {
                    if (value != null) {
                        // Type.TYPE columns are always created with the string extractor (see DataFactories), so the
                        // value here should always be String or null. Anything else is a parsing bug.
                        if (value instanceof String type) {
                            rowVisitor.visitType(type);
                        } else {
                            throw new IllegalStateException("Unexpected non-string value of TYPE field");
                        }
                    }
                }
                case PROPERTY -> {
                    if (value != null) {
                        processProperty(column, value);
                    }
                }
                case IGNORE -> {}
                default -> throw new IllegalStateException("Unexpected column type: " + headerEntries[column].type());
            }
        }

        @Override
        protected void onIdColumnsProcessed() throws IOException, RowProcessingException {
            startIdParser.finishRow();
            endIdParser.finishRow();
        }

        @Override
        protected void onRowAbort() {
            startIdParser.clear();
            endIdParser.clear();
        }

        /*
         * A relationship row that visited no TYPE column gets the default type of its file group at end of row;
         * if the file group has no default either, the row is collected as a bad entry and aborted.
         */
        @Override
        protected void onEndOfRow() throws MissingRelationshipTypeException {
            if (!rowVisitor.hasVisitedTypeDuringCurrentRow()) {
                if (defaultRelationshipType != null) {
                    rowVisitor.visitType(defaultRelationshipType);
                } else {
                    badCollector.collectMissingRelationshipType(file.path().toString(), lineNumber);
                    throw new MissingRelationshipTypeException("Type cannot be null");
                }
            }
        }
    }
}
