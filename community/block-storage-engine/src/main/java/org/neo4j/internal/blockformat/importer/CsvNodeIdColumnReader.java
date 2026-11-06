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
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.Map;
import org.eclipse.collections.api.list.primitive.IntList;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.blockformat.importer.CsvIdColumnReader.IdVisitor;
import org.neo4j.internal.blockformat.importer.exceptions.InternalParserException;
import org.neo4j.internal.blockformat.importer.exceptions.RowProcessingException;
import org.neo4j.io.fs.FileSystemAbstraction;

/**
 * Base of the {@link CsvIdColumnReader} implementations: reads only the id columns of node CSV files for the
 * id-mapping pass, emitting node-range markers as the assigned internal ids cross range boundaries. Subclasses
 * supply the {@link IdColumnsParser} of their id type.
 */
abstract class CsvNodeIdColumnReader extends AbstractCsvColumnReader<IdVisitor, NodeIdColumns>
        implements CsvIdColumnReader {

    private final long rangeSize;

    // Mutable state to keep track of the next node to call visitNodeRange on.
    private int nextRangeIndex;
    private long nextRangeStartId;

    CsvNodeIdColumnReader(
            FileSystemAbstraction fs,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            Collector badCollector,
            long rangeSize) {
        super(fs, encoding, headersByPath, csvConfig, badCollector);
        this.rangeSize = rangeSize;
        this.nextRangeIndex = 0;
        this.nextRangeStartId = 0;
    }

    private void advanceRange() {
        nextRangeIndex++;
        nextRangeStartId = nextRangeIndex * rangeSize;
    }

    @Override
    final NodeIdColumns extractIdColumns(Header.Entry[] headerEntries) {
        return NodeIdColumns.of(headerEntries);
    }

    @Override
    protected final AbstractCsvColumnReader<IdVisitor, NodeIdColumns>.AbstractFileProcessor createFileProcessor(
            FileGroup.NumberedFile file, IdVisitor idVisitor) {
        return new IdFileProcessor(file, idVisitor);
    }

    /** Processes only the id columns of a file; node-range bookkeeping spans all files of the group. */
    private class IdFileProcessor extends AbstractFileProcessor {
        private final IdVisitor idVisitor;
        private final IdColumnsParser idParser;
        // A file with no id columns at all: every row is an anonymous node.
        private final boolean anonymousRows;

        // Mutable state:
        private boolean firstRowOfFileEmitted;

        private IdFileProcessor(FileGroup.NumberedFile file, IdVisitor idVisitor) {
            super(file);
            this.idVisitor = idVisitor;
            this.anonymousRows = idColumns.allIndexes().isEmpty();
            this.firstRowOfFileEmitted = false;
            this.idParser = createIdParser(idColumns, headerEntries, new IdColumnsParser.IdSink() {
                @Override
                public void acceptString(String id) throws IOException {
                    visitNodeRangeIfNeeded(idVisitor.visit(id, idColumns.group(), file.path(), lineNumber));
                }

                @Override
                public void acceptLong(long id) throws IOException {
                    visitNodeRangeIfNeeded(idVisitor.visit(id, idColumns.group(), file.path(), lineNumber));
                }

                @Override
                public void acceptNone() throws IOException {
                    visitAnonymous();
                }
            });
        }

        /** Reserves an id slot for a row that declares no external id. */
        private void visitAnonymous() throws IOException {
            visitNodeRangeIfNeeded(idVisitor.visitAnonymousNode());
        }

        /**
         * Follows up an id visit by triggering {@link IdVisitor#visitNodeRange} when the current row is the first of
         * the file or the first of a new node range.
         */
        private void visitNodeRangeIfNeeded(long internalId) throws IOException {
            boolean isFirstRowOfFile = !firstRowOfFileEmitted;
            boolean isRangeBoundary = internalId == nextRangeStartId;
            if (isFirstRowOfFile || isRangeBoundary) {
                if (isRangeBoundary) {
                    advanceRange();
                }
                int currentRangeIndex = nextRangeIndex - 1;
                idVisitor.visitNodeRange(
                        currentRangeIndex, file.globalId(), byteOffsetOfFirstRowInChunk, offsetCursor, lineNumber);
                firstRowOfFileEmitted = true;
            }
        }

        @Override
        protected void processRow(ByteBuffer encodedBuffer) throws IOException {
            if (anonymousRows) {
                visitAnonymous();
                return;
            }
            IntList idColumnIndexes = idColumns.allIndexes();
            for (int i = 0; i < idColumnIndexes.size(); i++) {
                int idColumnIndex = idColumnIndexes.get(i);
                if (idColumnIndex >= columnsInCurrentRow) {
                    // The row ended before this id column, so this and every later id part is absent.
                    break;
                }
                int idColumnOffset = offsetCursor + idColumnIndex;
                int idStartOffset = idColumnOffset == 0 ? 0 : offsets[idColumnOffset - 1] + 1;
                int idEndOffset = offsets[idColumnOffset];
                try {
                    idParser.offer(
                            idColumnIndex,
                            idParser.parserFor(idColumnIndex).parse(encodedBuffer, idStartOffset, idEndOffset));
                } catch (InternalParserException e) {
                    recoverIdColumn(e, encodedBuffer, idStartOffset, idEndOffset);
                    idParser.clear();
                    // Abort the row on the first bad part; continuing would leak a partial id into the next row.
                    return;
                } catch (RowProcessingException e) {
                    throw new IllegalStateException("Node id sink cannot reject an id", e);
                }
            }
            try {
                idParser.finishRow();
            } catch (RowProcessingException e) {
                throw new IllegalStateException("Node id sink cannot reject an id", e);
            }
        }
    }
}
