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
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.io.fs.FileSystemAbstraction;

/**
 * Reads the ID columns from CSV files and passes them to a visitor. The ID columns are determined by the header entries of the files, which must be provided to the constructor.
 */
public interface CsvIdColumnReader extends CsvReader<CsvIdColumnReader.IdVisitor> {

    /**
     * A visitor for the ID values. The visitor will be called for each ID value in the files, and it will be passed either a String or a long depending on the type of the ID columns.
     */
    interface IdVisitor {
        /**
         * @return the internal ID assigned to the given external ID, or {@code -1} if there was an error
         * (e.g. duplicate external ID).
         */
        long visit(String id, Group group, Path file, long lineNumber) throws IOException;

        /**
         * @return the internal ID assigned to the given external ID, or {@code -1} if there was an error
         * (e.g. duplicate external ID).
         */
        long visit(long id, Group group, Path file, long lineNumber) throws IOException;

        /**
         * Reserves an internal ID for a node with no external ID.
         *
         * @return the internal ID reserved for the anonymous node.
         */
        long visitAnonymousNode() throws IOException;

        /**
         * Called for the first node of each file in a {@link FileGroup}, and additionally for the first node of every
         * range, i.e. whenever the assigned internal id reaches a multiple of the range size passed to classes
         * implementing this interface.
         * <p>
         * The parameters describe how to seek back to the row containing that first node:
         * <ul>
         *   <li>{@code fileId} is the global file id of the file in the {@link FileGroup} that contains the first node of the range.</li>
         *   <li>{@code byteOffsetOfFileChunk} is the byte offset, in the original-encoded file (i.e. before any
         *   conversion to UTF-8), of the first row of the file chunk that the column reader is currently
         *   processing. The receiver can seek to this offset in {@code file} and read forward.</li>
         *   <li>{@code separatorsToSkip} is the number of separator entries (commas and
         *   newlines, as produced by {@code OffsetCsvStream#indexSeparators}) to skip past from the start of that
         *   chunk in order to land at the row containing the first node of the range. A value of {@code 0}
         *   means the row begins at the very start of the chunk; a value of {@code K > 0} means the row begins
         *   one byte after the {@code K}-th separator.</li>
         *   <li>{@code lineNumber} is the 1-based line number, within the file, of the row containing the
         *   first node of the range.</li>
         * </ul>
         */
        void visitNodeRange(
                int nodeRangeIndex, int fileId, long byteOffsetOfFileChunk, int separatorsToSkip, long lineNumber)
                throws IOException;
    }

    /**
     * Factory method to create a CsvIdColumnReader.
     * Creates a String-based reader if the ID type is STRING, and a long-based reader if the ID type is INTEGER or ACTUAL.
     */
    static CsvIdColumnReader create(
            FileSystemAbstraction fs,
            boolean delimitIds,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            IdType idType,
            Collector collector,
            long rangeSize) {
        return switch (idType) {
            case STRING ->
                new StringIdCsvIdColumnReader(fs, delimitIds, encoding, headersByPath, csvConfig, collector, rangeSize);
            case INTEGER, ACTUAL ->
                new IntegerIdCsvIdColumnReader(fs, encoding, headersByPath, csvConfig, collector, rangeSize);
            case null -> throw new IllegalStateException("IdType must not be null");
        };
    }
}
