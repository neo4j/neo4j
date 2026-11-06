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
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.values.storable.Value;

/**
 * Reads all columns from CSV files and delivers each row to a {@link RowVisitor} as a stream of per-column
 * callbacks, terminated by {@link RowVisitor#endOfRow} or {@link RowVisitor#abortRow()}.
 * Null values (empty fields with no default) are silently dropped and {@link RowVisitor#visitProperty} is not called.
 * <br>
 * Column ordering: id-carrying columns ({@code :ID}, {@code :START_ID}, {@code :END_ID}) are always processed
 * before the remaining columns, regardless of their position in the CSV header. Any callback triggered by an id
 * column (e.g. {@link RowVisitor#visitProperty} for a named {@code :ID} column) therefore precedes all other per-row
 * callbacks. Implementations that extend this interface may rely on this guarantee (see
 * {@link CsvNodeAllColumnsReader.RowVisitor}).
 */
public interface CsvAllColumnsReader<V extends CsvAllColumnsReader.RowVisitor> extends CsvReader<V> {

    interface RowVisitor {

        /**
         * Maps header entries to property token IDs, one per column. Called once at the start of parsing; whether
         * real tokens are created is up to the implementation.
         * @param entries the {@link org.neo4j.internal.batchimport.input.csv.Header} entries of the file
         * @return the property token ID of each column, {@code NO_TOKEN} for non-property columns
         */
        int[] propertyIdsForHeaderEntries(Entry[] entries);

        /**
         * Signals that all columns in the current row have been visited successfully.
         * @param source the source file description this row came from, for reporting.
         * @param lineNumber the 1-based line number of this row in its source file (header counted), for reporting.
         */
        void endOfRow(String source, long lineNumber) throws IOException;

        /**
         * Signals that the current row was abandoned mid-parse due to malformed data. Any column values already
         * forwarded for this row via {@link #visitProperty} must be discarded so that the
         * partial state does not bleed into the next {@link #endOfRow(String, long)}.
         */
        void abortRow();

        /**
         * Called for each non-null property column value (and for named {@code :ID} columns).
         *
         * @param propertyId the column ID for the property column.
         * @param value      the parsed value as a Neo4j {@link Value}.
         */
        void visitProperty(int propertyId, Value value);
    }
}
