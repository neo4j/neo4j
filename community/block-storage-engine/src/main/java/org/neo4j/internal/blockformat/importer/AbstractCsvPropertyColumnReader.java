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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import org.eclipse.collections.api.list.primitive.IntList;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.CsvHeaderExtractor;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.internal.blockformat.importer.exceptions.InternalDataAfterQuoteException;
import org.neo4j.internal.blockformat.importer.exceptions.InternalIllegalQuoteException;
import org.neo4j.internal.blockformat.importer.exceptions.InternalParserException;
import org.neo4j.internal.blockformat.importer.exceptions.NotParsableValueException;
import org.neo4j.internal.blockformat.importer.exceptions.RowProcessingException;
import org.neo4j.internal.blockformat.importer.parsers.ColumnParser;
import org.neo4j.internal.blockformat.importer.parsers.StringParser;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * Reads every CSV column of a row, parses each value by its header entry's extractor, and routes the parsed values
 * to a {@link CsvAllColumnsReader.RowVisitor} via the entity-specific {@code processColumnValue}, followed by
 * {@link CsvAllColumnsReader.RowVisitor#endOfRow}. Values are typed by the column extractor — {@code int} →
 * {@link Integer}, {@code long} → {@link Long}, else {@link String}.
 */
public abstract class AbstractCsvPropertyColumnReader<
                V extends CsvAllColumnsReader.RowVisitor, C extends IdColumnLayout>
        extends AbstractCsvColumnReader<V, C> implements CsvAllColumnsReader<V> {

    protected final StringParser stringParser;
    private final Collector propertyColumnBadCollector;

    /**
     * @param collectorFactory supplies where problems found in a property column go, and where problems found in an
     *     id column, or in the row's column count, go.
     */
    public AbstractCsvPropertyColumnReader(
            FileSystemAbstraction fs,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            CollectorFactory collectorFactory) {
        super(fs, encoding, headersByPath, csvConfig, collectorFactory.idColumnCollector());

        this.propertyColumnBadCollector = collectorFactory.propertyCollector();
        this.stringParser = new StringParser(csvConfig, chunkSize);
    }

    /**
     * Parser for a single id column of this reader's id type, shared with the id-mapping pass so a given column is
     * parsed identically everywhere.
     */
    abstract ColumnParser idColumnParser(Header.Entry entry);

    /**
     * Reads rows of {@code file} into {@code visitor} until the read position passes
     * {@link CsvHeaderExtractor#ESTIMATE_SAMPLE_SIZE}; since chunks are read whole, at most one chunk past that
     * budget can be read.
     *
     * @return the bytes read and the information needed to extrapolate the sample to the full file size.
     */
    public final SampledBytes sampleFile(NumberedFile file, V visitor, boolean firstLineIsHeader) throws IOException {
        AbstractFileProcessor processor = createSamplingFileProcessor(file, visitor);
        processor.process(firstLineIsHeader);
        return new SampledBytes(processor.position, processor.sourceSize, processor.compressionRatio);
    }

    /**
     * Creates the sampling processor for one file: as {@link #createFileProcessor}, but stopping once the read
     * position passes {@link CsvHeaderExtractor#ESTIMATE_SAMPLE_SIZE}.
     */
    protected abstract AbstractFileProcessor createSamplingFileProcessor(NumberedFile file, V visitor);

    /** Decides, before each row, whether reading should stop. Receives the current byte position in the file. */
    @FunctionalInterface
    interface StoppingStrategy {
        boolean shouldStopBeforeRow(long position);
    }

    /** Never stops: read until end of file. Used for whole-file (non-range) processing. */
    static final class ReadToEndOfFile implements StoppingStrategy {
        @Override
        public boolean shouldStopBeforeRow(long position) {
            return false;
        }
    }

    /** Stops once the read position passes {@link CsvHeaderExtractor#ESTIMATE_SAMPLE_SIZE}. Used for sampling. */
    static final class SamplerStopper implements StoppingStrategy {
        @Override
        public boolean shouldStopBeforeRow(long position) {
            return position > CsvHeaderExtractor.ESTIMATE_SAMPLE_SIZE;
        }
    }

    protected abstract class AllColumnsFileProcessor extends AbstractFileProcessor {
        protected final V rowVisitor;
        private final StoppingStrategy stoppingStrategy;
        private final String source;
        private final ColumnParser[] columnParsers;
        private final boolean[] idColumnByIndex;
        private final int[] nonIdColumnIndexes;
        private final int[] propertyIdByColumnIndex;

        /**
         * @param idColumnTypes header column types parsed by the reader's idColumnParser; all other columns use
         *     standard extractor resolution.
         * @param stoppingStrategy consulted before each row; reading stops when it returns {@code true}.
         */
        protected AllColumnsFileProcessor(
                NumberedFile file, V rowVisitor, Set<Type> idColumnTypes, StoppingStrategy stoppingStrategy) {
            super(file);
            this.stoppingStrategy = stoppingStrategy;
            this.rowVisitor = rowVisitor;
            this.source = file.path().toString();
            this.columnParsers = new ColumnParser[nbrOfColumns];
            for (int i = 0; i < nbrOfColumns; i++) {
                columnParsers[i] = idColumnTypes.contains(headerEntries[i].type())
                        ? idColumnParser(headerEntries[i])
                        : ColumnParsers.resolve(headerEntries[i], stringParser, csvConfig);
            }
            this.idColumnByIndex = new boolean[nbrOfColumns];
            IntList idColumnIndexes = idColumns.allIndexes();
            for (int i = 0; i < idColumnIndexes.size(); i++) {
                idColumnByIndex[idColumnIndexes.get(i)] = true;
            }
            this.nonIdColumnIndexes = new int[nbrOfColumns - idColumnIndexes.size()];
            for (int i = 0, arrayIndex = 0; i < nbrOfColumns; i++) {
                if (!idColumnByIndex[i]) {
                    nonIdColumnIndexes[arrayIndex] = i;
                    arrayIndex++;
                }
            }

            this.propertyIdByColumnIndex = rowVisitor.propertyIdsForHeaderEntries(headerEntries);
        }

        @Override
        protected boolean shouldStopBeforeRow() {
            return stoppingStrategy.shouldStopBeforeRow(position);
        }

        @Override
        protected void processRow(ByteBuffer encodedBuffer) throws IOException {
            try {
                processColumns(encodedBuffer);
            } catch (RowProcessingException ignored) {
                onRowAbort();
                rowVisitor.abortRow();
            }
        }

        private void processColumns(ByteBuffer encodedBuffer) throws IOException, RowProcessingException {
            IntList idColumnIndexes = idColumns.allIndexes();
            for (int i = 0; i < idColumnIndexes.size(); i++) {
                int idColumnIndex = idColumnIndexes.get(i);
                // A row can end before its trailing columns, which may include ID columns. Only process the
                // columns the row actually has; the id parser assembles an id from the present parts.
                if (idColumnIndex < columnsInCurrentRow) {
                    processColumn(encodedBuffer, idColumnIndex);
                }
            }
            onIdColumnsProcessed();
            for (int nonIdColumnIndex : nonIdColumnIndexes) {
                // A missing trailing property or label is simply absent.
                if (nonIdColumnIndex < columnsInCurrentRow) {
                    processColumn(encodedBuffer, nonIdColumnIndex);
                }
            }
            onEndOfRow();
            rowVisitor.endOfRow(source, lineNumber);
        }

        private void processColumn(ByteBuffer encodedBuffer, int col) throws IOException, RowProcessingException {
            int colOffset = offsetCursor + col;
            int startOffset = colOffset == 0 ? 0 : (int) offsets[colOffset - 1] + 1;
            int endOffset = (int) offsets[colOffset];
            Object value;
            try {
                value = columnParsers[col].parse(encodedBuffer, startOffset, endOffset);
            } catch (InternalParserException e) {
                if (idColumnByIndex[col]) {
                    recoverIdColumn(e, encodedBuffer, startOffset, endOffset);
                } else {
                    recoverPropertyColumn(e, col, encodedBuffer, startOffset, endOffset);
                }
                throw e;
            }
            processColumnValue(col, value);
        }

        /**
         * The {@link #recoverIdColumn} counterpart for a parse-time exception found in a property column. Dispatches the same
         * way, except that a value not fitting the type its column declares is a bad property rather than an invalid
         * id, and that everything is reported to {@link #propertyColumnBadCollector}.
         *
         * @param column index of the property column that failed to parse.
         */
        private void recoverPropertyColumn(
                InternalParserException e, int column, ByteBuffer encodedBuffer, int startOffset, int endOffset) {
            String source = file.path().toString();
            String columnValue = decodeColumn(encodedBuffer, startOffset, endOffset);
            switch (e) {
                case InternalDataAfterQuoteException ignored ->
                    propertyColumnBadCollector.collectDataAfterQuote(source, lineNumber, columnValue);
                case InternalIllegalQuoteException ignored ->
                    propertyColumnBadCollector.collectIllegalQuote(source, lineNumber, columnValue);
                case NotParsableValueException ignored ->
                    propertyColumnBadCollector.collectBadProperty(
                            source, lineNumber, headerEntries[column].name(), columnValue, e.getMessage());
            }
        }

        /**
         * Hook invoked after the id columns present in the row have been processed, before its non-id columns. Node
         * implementations use it to finalize the row's external id from those present columns; a row that ended
         * before some of its trailing id columns still gets an id from the parts it has.
         */
        protected void onIdColumnsProcessed() throws IOException, RowProcessingException {}

        /**
         * Hook invoked just before {@link CsvAllColumnsReader.RowVisitor#abortRow()} whenever a row is aborted, e.g.
         * when a column fails to parse or a required relationship type is missing.
         */
        protected void onRowAbort() {}

        /**
         * Hook invoked at the end of a successfully parsed row; implementations may throw {@link
         * RowProcessingException} when a valid entity can't be constructed from the row.
         */
        protected abstract void onEndOfRow() throws RowProcessingException;

        /**
         * Routes a parsed column value to the row visitor. Invoked for every column present in the row, id columns
         * first; entity-specific implementations decide what each column type contributes.
         */
        protected abstract void processColumnValue(int column, Object value) throws IOException, RowProcessingException;

        protected void processProperty(int column, Object value) {
            int propertyId = propertyIdByColumnIndex[column];
            if (propertyId != NO_TOKEN) {
                Value propertyValue = value instanceof Value v ? v : Values.of(value);
                rowVisitor.visitProperty(propertyId, propertyValue);
            }
        }
    }
}
