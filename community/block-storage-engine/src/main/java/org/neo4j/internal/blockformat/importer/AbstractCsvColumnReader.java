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

import static org.neo4j.importing.sleipnir.csv.CsvStream.TARGET_ENCODING;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.csv.reader.BufferOverflowException;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.csv.reader.Magic;
import org.neo4j.csv.reader.Readables;
import org.neo4j.importing.sleipnir.csv.CsvStream;
import org.neo4j.importing.sleipnir.csv.CsvStreamFactory;
import org.neo4j.importing.sleipnir.csv.Dialect;
import org.neo4j.importing.sleipnir.csv.OffsetCsvStream;
import org.neo4j.importing.sleipnir.csv.QuoteMode;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.blockformat.importer.exceptions.InternalDataAfterQuoteException;
import org.neo4j.internal.blockformat.importer.exceptions.InternalIllegalQuoteException;
import org.neo4j.internal.blockformat.importer.exceptions.InternalParserException;
import org.neo4j.internal.blockformat.importer.exceptions.NotParsableValueException;
import org.neo4j.io.fs.FileSystemAbstraction;

/**
 * Base class for all CSV column readers. Handles chunked file reading, separator indexing, and row iteration.
 * Subclasses bind {@code C} to the {@link IdColumnLayout} of their entity type, extract it via
 * {@link #extractIdColumns} and implement {@link #createFileProcessor} to define per-row processing.
 */
public abstract class AbstractCsvColumnReader<V, C extends IdColumnLayout> implements CsvReader<V> {

    protected final FileSystemAbstraction fs;
    protected final int chunkSize;
    protected final Map<Path, Header> headersByPath;
    protected final Configuration csvConfig;
    protected final Charset flagEncoding;
    private final Map<Charset, EncodingConverter> convertersByEncoding;
    protected int[] offsets;
    protected final Collector badCollector;

    protected AbstractCsvColumnReader(
            FileSystemAbstraction fs,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            Collector badCollector) {
        this.fs = fs;
        this.chunkSize = csvConfig.bufferSize();
        this.headersByPath = headersByPath;
        this.csvConfig = csvConfig;
        this.flagEncoding = encoding;
        this.convertersByEncoding = new HashMap<>();
        this.offsets = new int[0];
        this.badCollector = badCollector;
    }

    /**
     * Returns a converter from the given source encoding to {@link CsvStream#TARGET_ENCODING}, reusing a cached
     * instance for repeated encodings. The returned converter is stateful and must be {@link EncodingConverter#reset()}
     * before each file.
     */
    private EncodingConverter converterFor(Charset encoding) {
        return convertersByEncoding.computeIfAbsent(
                encoding, e -> EncodingConverter.create(e, TARGET_ENCODING, chunkSize));
    }

    @Override
    public final void processFileGroup(FileGroup fileGroup, V visitor) throws IOException {
        boolean firstLineIsHeader = true;
        for (FileGroup.NumberedFile file : fileGroup.files()) {
            createFileProcessor(file, visitor).process(firstLineIsHeader);
            firstLineIsHeader = false;
        }
    }

    /**
     * The outcome of sampling a file.
     *
     * @param bytesRead decompressed bytes read into the sample
     * @param sourceSize decompressed size of the source, or -1 if it is unknown because the source was not produced
     *     in full
     * @param compressionRatio compressed bytes per decompressed byte observed for the source, or 1.0 if it is not
     *     compressed or no decompressed bytes have been served yet
     */
    public record SampledBytes(long bytesRead, long sourceSize, double compressionRatio) {
        public SampledBytes {
            assert compressionRatio > 0.0 : "compressionRatio must be positive, was " + compressionRatio;
        }
    }

    /**
     * Extracts the id-column layout of this reader's entity type from the header entries. Called once per
     * {@link AbstractFileProcessor}.
     */
    abstract C extractIdColumns(Header.Entry[] headerEntries);

    /**
     * Creates the processor for one file; the processor derives its id-column layout via {@link #extractIdColumns}.
     */
    protected abstract AbstractFileProcessor createFileProcessor(FileGroup.NumberedFile file, V visitor);

    /**
     * Assembler for one id-column set of this reader's id type, emitting to {@code sink}. Called from file-processor
     * constructor bodies, once per id-column set.
     */
    abstract IdColumnsParser createIdParser(
            NodeIdColumns nodeIdColumns, Header.Entry[] headerEntries, IdColumnsParser.IdSink sink);

    /**
     * Appends a single {@code '\n'} byte to the given read-mode buffer so the final row gets indexed and processed
     * like any other row. Returns the same buffer if it has spare capacity, otherwise returns a {@code +1}-byte
     * copy. Caller is responsible for checking that the trailing newline is actually missing before invoking.
     */
    private static ByteBuffer appendNewline(ByteBuffer buffer) {
        if (buffer.limit() < buffer.capacity()) {
            int oldLimit = buffer.limit();
            buffer.limit(oldLimit + 1);
            buffer.put(oldLimit, (byte) '\n');
            return buffer;
        }
        // No headroom (e.g. IdentityConverter on a fully-filled buffer); copy into a +1 buffer.
        ByteBuffer expanded = ByteBuffer.allocate(buffer.limit() + 1).order(buffer.order());
        expanded.put(buffer);
        expanded.put((byte) '\n');
        expanded.flip();
        return expanded;
    }

    /**
     * Base class for common logic when processing files.
     * Used to process a single file. Cannot be reused.
     */
    protected abstract class AbstractFileProcessor {
        protected final FileGroup.NumberedFile file;
        protected final Entry[] headerEntries;
        protected final int nbrOfColumns;
        protected final C idColumns;

        // Mutable state:
        // Set once at the start of process(), based on the file's byte-order mark (if any).
        protected EncodingConverter encodingConverter;
        protected long lineNumber;
        protected int offsetCursor;
        protected long position;
        // Decompressed size of the source, or -1 while it is unknown because the source was not produced in full.
        protected long sourceSize = -1;
        // Compressed bytes per decompressed byte observed for the source; 1.0 for an uncompressed source or before
        // any decompressed bytes are served.
        protected double compressionRatio = 1.0;
        // Original-file byte offset of the first row currently in the encoded buffer. Reset to 0 per file;
        // advanced after each chunk's postProcess by the source-byte size of the consumed prefix.
        protected long byteOffsetOfFirstRowInChunk;
        // Number of columns the row about to be processed actually has, which can be fewer than nbrOfColumns.
        protected int columnsInCurrentRow;

        protected AbstractFileProcessor(FileGroup.NumberedFile file) {
            this.file = file;
            this.headerEntries = headersByPath.get(file.path()).entries();
            this.nbrOfColumns = headerEntries.length;
            this.idColumns = extractIdColumns(headerEntries);
            this.offsetCursor = 0;
            this.lineNumber = 1;
            this.position = 0;
            this.byteOffsetOfFirstRowInChunk = 0;
        }

        /** File byte where the first row of the first chunk starts. Default: 0. */
        protected long startByteOffset() {
            return 0;
        }

        /**
         * Hook invoked once after the first chunk has been read and validated, before the row loop starts.
         * Default behavior skips the header line if {@code firstLineIsHeader} is {@code true}.
         */
        protected void onFirstChunkRead(boolean firstLineIsHeader) {
            if (firstLineIsHeader) {
                offsetCursor += nbrOfColumns;
                lineNumber++;
            }
        }

        /** Hook consulted before each row; returning {@code true} ends iteration. Default: never stops. */
        protected boolean shouldStopBeforeRow() {
            return false;
        }

        /**
         * Process the file.
         */
        final void process(boolean firstLineIsHeader) throws IOException {
            boolean firstChunk = true;
            try (var source = PositionedByteSource.open(
                    fs, Readables.adaptForSampling(file.path(), csvConfig.readIsForSampling()))) {
                long fileSize = source.size();

                // Honor a byte-order mark the same way the old importer does: switch to the encoding it implies and
                // strip its bytes. A BOM only ever sits at the very start of the file, so it is skipped only when
                // reading from offset 0; node markers already point past it.
                Magic magic = source.magic();
                long bomLength = magic.impliesEncoding() ? magic.length() : 0;
                encodingConverter = converterFor(magic.impliesEncoding() ? magic.encoding() : flagEncoding);
                encodingConverter.reset();

                ByteBuffer buffer = ByteBuffer.allocate(chunkSize).order(ByteOrder.LITTLE_ENDIAN);
                ByteBuffer encodedBuffer = encodingConverter.allocateTargetBuffer(buffer);
                OffsetCsvStream csvStream = CsvStreamFactory.create(new Dialect(
                                csvConfig.delimiter(), csvConfig.quotationCharacter(), csvConfig.legacyStyleQuoting())
                        .withQuoteMode(QuoteMode.ANYWHERE));

                long startByteOffset = Math.max(startByteOffset(), bomLength);
                position = startByteOffset;
                byteOffsetOfFirstRowInChunk = startByteOffset;

                // Loop over chunks of the file. The size of a compressed source is only known once its end
                // has been reached; until then -1 stands in for it.
                boolean atEof = false;
                while (!atEof && (fileSize < 0 || position < fileSize)) {
                    encodingConverter.limitInputBuffer(buffer, encodedBuffer);
                    int read = source.read(buffer, position);
                    buffer.flip();

                    fileSize = source.size();
                    sourceSize = fileSize;
                    compressionRatio = source.compressionRatio();
                    if (read <= 0 && fileSize >= 0 && position >= fileSize) {
                        break;
                    }
                    atEof = fileSize >= 0 && position + read >= fileSize;
                    encodedBuffer = encodingConverter.convert(buffer, encodedBuffer, atEof);
                    encodedBuffer = preprocessBuffer(atEof, encodedBuffer);
                    int requiredOffsets = csvStream.destinationCapacityFor(encodedBuffer.limit());
                    if (offsets.length < requiredOffsets) {
                        // Re-encoding can grow a chunk past chunkSize, and so can the newline added at the end.
                        offsets = new int[requiredOffsets];
                    }
                    // We always start at the beginning of a row, so we must reset the csvStream in between chunks.
                    csvStream.reset();
                    int offsetSize = csvStream.indexSeparators(encodedBuffer, 0, offsets);

                    int firstRowColumns = countColumnsForRow(encodedBuffer, offsetSize);
                    boolean atLeastOneFullLine = firstRowColumns != -1 && offsetSize >= firstRowColumns;
                    if (!atLeastOneFullLine) {
                        // We need at least one full line of offsets.

                        // We might get here for two different reasons:
                        // 1) There were not enough separators while we read a whole chunk of ID data, and there is more
                        //    data to come. Then we throw a BufferOverflowException.
                        // 2) There were not enough separators while we read a whole chunk of ID data, but we're at the
                        //    end of the file. Then, we first see if we have unmatched quotes (validateEnd),
                        //    because that is likely causing us not to get a final offset at the end of the data.
                        if (atEof) {
                            csvStream.validateEnd();
                        }
                        throw new BufferOverflowException(chunkSize, file.path().toString(), lineNumber);
                    }

                    if (firstChunk) {
                        onFirstChunkRead(firstLineIsHeader);
                        firstChunk = false;
                    }

                    // Main loop to process all rows in the current chunk.
                    while (offsetCursor < offsetSize) {
                        if (shouldStopBeforeRow()) {
                            return;
                        }
                        int cols = countColumnsForRow(encodedBuffer, offsetSize);
                        if (isZeroLengthLine(cols, encodedBuffer)) {
                            offsetCursor += cols;
                            lineNumber++;
                            continue;
                        }
                        if (cols != nbrOfColumns) {
                            if (cols == -1) {
                                // The chunk ends in the middle of this row.
                                break;
                            }
                            if (cols > nbrOfColumns) {
                                // More columns. Report them and carry on parsing the row's known columns.
                                reportExtraColumns(cols, encodedBuffer);
                            }
                            // A row with fewer columns simply ends early: its trailing columns, including trailing
                            // ID columns, are absent. The parsers assemble an id from the ID parts the row has.
                        }

                        columnsInCurrentRow = cols;
                        processRow(encodedBuffer);
                        offsetCursor += cols;
                        lineNumber++;
                    }

                    postProcess(encodedBuffer, read, offsetSize);
                }
                csvStream.validateEnd();
            }
        }

        /**
         * @return whether the row about to be processed is a line holding no characters at all, which carries no
         * columns and is therefore not a row. A line holding a single empty or whitespace-only value is a row, as is
         * a line holding only a delimiter.
         */
        private boolean isZeroLengthLine(int cols, ByteBuffer buffer) {
            if (cols != 1) {
                return false;
            }
            int startOffset = offsetCursor == 0 ? 0 : offsets[offsetCursor - 1] + 1;
            int endOffset = offsets[offsetCursor];
            if (startOffset < endOffset && buffer.get(endOffset - 1) == '\r') {
                endOffset--;
            }
            return startOffset == endOffset;
        }

        private int countColumnsForRow(ByteBuffer buffer, int offsetSize) {
            int columns = 1;
            while (true) {
                int offsetIndex = offsetCursor + columns - 1;
                if (offsetIndex >= offsetSize) {
                    // We have reached the end of the offsets we found in this chunk, but we haven't found a newline
                    // yet. We need to save the whole line in the encoded buffer and stitch it with the next chunk
                    // to find the newline and count the columns correctly.
                    return -1;
                }
                int offset = offsets[offsetIndex];
                char charAtOffset = (char) buffer.get(offset);
                if (charAtOffset == '\n') {
                    return columns;
                }
                columns++;
            }
        }

        /** Report every column beyond the header's column count to the bad collector. */
        private void reportExtraColumns(int cols, ByteBuffer encodedBuffer) {
            for (int i = nbrOfColumns; i < cols; i++) {
                int startOffset = (int) offsets[offsetCursor + i - 1] + 1;
                int endOffset = (int) offsets[offsetCursor + i];
                badCollector.collectExtraColumns(
                        file.path().toString(), lineNumber, decodeColumn(encodedBuffer, startOffset, endOffset));
            }
        }

        /**
         * Decode a column's UTF-8 byte range from the encoded buffer back to a {@link String}, e.g. for use in
         * bad-collector reports. A trailing {@code '\r'} of a CRLF-terminated row's last column is not part of the
         * column value and is left out. Does not modify the buffer's position or limit.
         */
        protected final String decodeColumn(ByteBuffer encodedBuffer, int startOffset, int endOffset) {
            if (startOffset < endOffset && encodedBuffer.get(endOffset - 1) == '\r') {
                endOffset--;
            }
            return TARGET_ENCODING
                    .decode(encodedBuffer.slice(startOffset, endOffset - startOffset))
                    .toString();
        }

        /**
         * Dispatch a parse-time exception found in an <em>ID</em> column to the appropriate {@link Collector} method,
         * decoding the offending column once for the reported value:
         * <ul>
         *  <li>{@link InternalDataAfterQuoteException} → {@link Collector#collectDataAfterQuote}</li>
         *  <li>{@link InternalIllegalQuoteException}   → {@link Collector#collectIllegalQuote}</li>
         *  <li>{@link NotParsableValueException} → {@link Collector#collectInvalidID}</li>
         * </ul>
         */
        protected final void recoverIdColumn(
                InternalParserException e, ByteBuffer encodedBuffer, int startOffset, int endOffset) {
            String columnValue = decodeColumn(encodedBuffer, startOffset, endOffset);
            switch (e) {
                case InternalDataAfterQuoteException ignored ->
                    badCollector.collectDataAfterQuote(file.path().toString(), lineNumber, columnValue);
                case InternalIllegalQuoteException ignored ->
                    badCollector.collectIllegalQuote(file.path().toString(), lineNumber, columnValue);
                case NotParsableValueException ignored ->
                    badCollector.collectInvalidID(
                            file.path().toString(), lineNumber, columnValue, idColumns.entityType());
            }
        }

        /**
         * Processes a single row by reading the column offsets, parsing the values from the encoded buffer and
         * forwarding them to the visitor. Implementations decide which subset of columns is parsed and visited
         * (e.g. only ID columns or all columns).
         * <p>
         * Called once per row in the current chunk after column-count validation.
         */
        protected abstract void processRow(ByteBuffer encodedBuffer) throws IOException;

        /**
         * Post-processes the chunk after all complete rows in it have been handled, in preparation for reading the
         * next chunk:
         * <ul>
         *  <li>Reset {@code offsetCursor} so the next chunk starts fresh at offset 0.</li>
         *  <li>Advance {@code position} by the number of bytes just consumed.</li>
         *  <li>Stitch the partial trailing row of the current chunk to the front of the next chunk by compacting
         *      the encoded buffer.</li>
         * </ul>
         */
        private void postProcess(ByteBuffer encodedBuffer, int read, int offsetSize) throws CharacterCodingException {
            if (offsetCursor > offsetSize || offsetCursor <= 0) {
                // We are guaranteed to have at least one full line, otherwise we throw a BufferOverflowException.
                // Therefore, offsetCursor will never be 0 when we get here. In the main loop we take care
                // not to advance offsetCursor beyond offsetSize.
                throw new IllegalStateException(
                        "offset cursor %d illegally positioned for offset size %d".formatted(offsetCursor, offsetSize));
            }

            int leftOversStart = offsets[offsetCursor - 1] + 1;
            // The encoded prefix [0, leftOversStart) corresponds to some number of source-encoded bytes.
            // Advance our running original-file byte offset so that for the next chunk it points to the
            // first byte of what is currently the leftover row.
            byteOffsetOfFirstRowInChunk += encodingConverter.sourceBytesFor(encodedBuffer, 0, leftOversStart);
            encodedBuffer.position(leftOversStart);
            // This is the stitching:
            encodedBuffer.compact();
            // Next chunk with stitching will always start at the beginning of a row, so we can reset the offset cursor
            // to 0.
            offsetCursor = 0;
            position += read;
        }
    }

    private static ByteBuffer preprocessBuffer(boolean atEof, ByteBuffer encodedBuffer) {
        boolean shouldAddNewLineAtEOF =
                atEof && encodedBuffer.limit() > 0 && encodedBuffer.get(encodedBuffer.limit() - 1) != (byte) '\n';
        if (shouldAddNewLineAtEOF) {
            encodedBuffer = appendNewline(encodedBuffer);
        }
        return encodedBuffer;
    }
}
