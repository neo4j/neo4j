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
import java.util.Map;
import org.eclipse.collections.api.list.primitive.IntList;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.collection.RawIterator;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.CharReadable;
import org.neo4j.csv.reader.CharSeeker;
import org.neo4j.csv.reader.CharSeekers;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.csv.reader.Extractor;
import org.neo4j.csv.reader.Mark;
import org.neo4j.csv.reader.Readables;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.IdValueBuilder;

/**
 * This is just a reference implementation of {@link CsvIdColumnReader} that uses a {@link CharSeeker} to read the ID columns.
 * It is not optimized for performance, but it should be correct and can be used in tests to verify the correctness of more optimized implementations.
 * <p>
 * It also maintains some behaviors from {@link org.neo4j.internal.batchimport.input.csv.CsvInputParser} that we want
 * to document with tests, but not keep in the new production implementations of {@link CsvIdColumnReader}.
 */
public class BufferCharSeekerCsvIdColumnReader implements CsvIdColumnReader {

    private final IdValueBuilder idValueBuilder;
    private final Charset encoding;
    private final Map<Path, Header> headersByPath;
    private final Configuration csvConfig;
    private final Collector badCollector;
    private final Extractor<String> stringExtractor;

    public BufferCharSeekerCsvIdColumnReader(
            boolean delimitIds,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            Collector badCollector,
            Extractor<String> stringExtractor) {
        this.idValueBuilder = new IdValueBuilder(delimitIds);
        this.encoding = encoding;
        this.headersByPath = headersByPath;
        this.csvConfig = csvConfig;
        this.badCollector = badCollector;
        this.stringExtractor = stringExtractor;
    }

    @Override
    public void processFileGroup(FileGroup fileGroup, IdVisitor idVisitor) throws IOException {
        // This reference implementation deliberately does not call IdVisitor#visitNodeRange — it exists only to
        // verify the production readers' visit/visit semantics, not their range-emission behavior.
        new FileGroupProcessor(fileGroup, idVisitor).process();
    }

    private class FileGroupProcessor {
        private final RawIterator<CharReadable, IOException> fileIterator;
        private final IdVisitor idVisitor;
        private Mark mark;
        private Header.Entry[] headerEntries;
        private IntList idColumnIndexes;
        private Group idGroup;
        // true: One long ID column. False: one or multiple String ID columns.
        private boolean longIdColumn;
        // True when an id column of the current row held a value that failed extraction. Such a row is
        // bad-collected and skipped, never visited — not even as an anonymous node.
        private boolean invalidIdInRow;

        FileGroupProcessor(FileGroup fileGroup, IdVisitor idVisitor) {
            this.fileIterator = Readables.individualFiles(
                    csvConfig, encoding, fileGroup.streamPaths().toArray(Path[]::new));
            this.idVisitor = idVisitor;
        }

        void process() throws IOException {
            boolean atHeader = true;
            while (fileIterator.hasNext()) {
                CharReadable reader = fileIterator.next();
                CharSeeker charSeeker = CharSeekers.charSeeker(reader, csvConfig, true, EntityType.NODE);
                mark = new Mark();
                if (atHeader) {
                    if (!processHeader(reader.file(), charSeeker)) {
                        return;
                    }
                    atHeader = false;
                }
                readFileContents(charSeeker, reader.file());
            }
        }

        /**
         * @return {@code true} if the rest of the FileGroup should be processed, {@code false} if the FileGroup should be skipped (i.e. no ID columns).
         */
        private boolean processHeader(Path file, CharSeeker charSeeker) throws IOException {
            headerEntries = headersByPath.get(file).entries();
            var idColumns = NodeIdColumns.of(headerEntries);
            idColumnIndexes = idColumns.allIndexes();
            idGroup = idColumns.group();

            boolean foundStringIdColumn = false;
            boolean foundLongIdColumn = false;
            for (int i = 0; i < idColumnIndexes.size(); i++) {
                int idColumnIndex = idColumnIndexes.get(i);
                Extractor<?> extractor = headerEntries[idColumnIndex].extractor();
                switch (extractor.name()) {
                    case String s
                    when s.equals(String.class.getSimpleName()) -> {
                        if (foundLongIdColumn) {
                            throw new IllegalStateException(
                                    "Cannot have both String and long ID columns in file " + file);
                        }
                        foundStringIdColumn = true;
                    }
                    case String s
                    when s.equals(long.class.getSimpleName()) -> {
                        if (foundStringIdColumn) {
                            throw new IllegalStateException(
                                    "Cannot have both String and long ID columns in file " + file);
                        } else if (foundLongIdColumn) {
                            throw new IllegalStateException("Cannot have multiple long ID columns in file " + file);
                        }
                        foundLongIdColumn = true;
                    }
                    default ->
                        throw new IllegalStateException(
                                "Unsupported ID column type " + extractor.name() + " in file " + file);
                }
            }
            this.longIdColumn = foundLongIdColumn;

            if (idColumnIndexes.isEmpty()) {
                return false;
            }

            // skip header
            // (and no: you cannot just do charSeeker.seek(mark, '\n') because that fucks up the line number.
            for (int i = 0; i < headerEntries.length; i++) {
                charSeeker.seek(mark, csvConfig.delimiter());
            }
            return true;
        }

        private void readFileContents(CharSeeker charSeeker, Path path) throws IOException {
            do {
                idValueBuilder.clear();
                invalidIdInRow = false;
                long lineNumber = charSeeker.lineNumber();

                int currentColumnIndex = -1;
                // Read all ID columns, skipping non-ID columns in between
                for (int i = 0; i < idColumnIndexes.size(); i++) {
                    int idColumnIndex = idColumnIndexes.get(i);
                    // Skip to and read next id column
                    while (idColumnIndex > currentColumnIndex) {
                        if (!charSeeker.seek(mark, csvConfig.delimiter())) {
                            // Done with this file
                            return;
                        }
                        currentColumnIndex++;
                        if (mark.isEndOfLine()) {
                            // We're at the end of the line, break and visit an ID with what we have.
                            break;
                        }
                    }

                    if (currentColumnIndex != idColumnIndex) {
                        // The line ended before we reached the next ID column, break and visit an ID with what we have.
                        break;
                    }

                    Header.Entry headerEntry = headerEntries[idColumnIndex];
                    var extractor = headerEntry.extractor();
                    Object extractedId = getExtractedId(charSeeker, extractor, lineNumber);
                    idValueBuilder.part(extractor.isEmpty(extractedId) ? null : extractedId, headerEntry);

                    if (mark.isEndOfLine()) {
                        // We're at the end of the line, break and visit an ID with what we have.
                        break;
                    }
                }

                // Skip non-id columns after the last ID column
                while (!mark.isEndOfLine() && currentColumnIndex < headerEntries.length - 1) {
                    if (!charSeeker.seek(mark, csvConfig.delimiter())) {
                        // Done with this file
                        return;
                    }
                    currentColumnIndex++;
                }

                // Report any extra columns.
                while (!mark.isEndOfLine()) {
                    charSeeker.seek(mark, csvConfig.delimiter());
                    String value = charSeeker.tryExtract(mark, stringExtractor);
                    badCollector.collectExtraColumns(charSeeker.sourceDescription(), lineNumber, value);

                    currentColumnIndex++;
                }

                while (!mark.isEndOfLine()) {
                    charSeeker.seek(mark, csvConfig.delimiter());
                    currentColumnIndex++;
                }

                if (!idValueBuilder.isEmpty()) {
                    Object idValue = idValueBuilder.value();
                    if (longIdColumn) {
                        idVisitor.visit((long) idValue, idGroup, path, lineNumber);
                    } else {
                        idVisitor.visit((String) idValue, idGroup, path, lineNumber);
                    }
                } else if (!invalidIdInRow) {
                    // The row declared no external id (every id column absent or empty), so it is an anonymous node,
                    // the same as the legacy CsvInputParser produces for such a row.
                    idVisitor.visitAnonymousNode();
                }
            } while (true);
        }

        private Object getExtractedId(CharSeeker charSeeker, Extractor<?> extractor, long lineNumber) {
            try {
                return charSeeker.tryExtract(mark, extractor);
            } catch (Exception e) {
                invalidIdInRow = true;
                // stringExtractor should never fail
                String value = charSeeker.tryExtract(mark, stringExtractor);
                badCollector.collectInvalidID(charSeeker.sourceDescription(), lineNumber, value, EntityType.NODE);
                return null;
            }
        }
    }
}
