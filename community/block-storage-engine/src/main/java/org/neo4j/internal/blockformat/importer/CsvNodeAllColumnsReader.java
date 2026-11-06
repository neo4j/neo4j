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
import java.util.function.BooleanSupplier;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;

/**
 * {@link CsvAllColumnsReader} for node CSV files: in addition to property and label callbacks, each row's external
 * node id is also delivered to the {@link RowVisitor}.
 */
public interface CsvNodeAllColumnsReader extends CsvAllColumnsReader<CsvNodeAllColumnsReader.RowVisitor> {

    /**
     * Reads {@code file} starting at {@code nodeMarker} until {@code shouldStop} returns {@code true} (checked before
     * each row) or end of file is reached. {@code nodeMarker.fileId()} must match {@code file.globalId()}.
     *
     * @param file the file to read from.
     * @param nodeMarker the position to start reading from.
     * @param visitor the visitor to receive callbacks for each column and row.
     * @param shouldStop consulted before each row; when it returns {@code true}, reading stops without consuming the
     *     next row.
     */
    void processFromNodeMarker(
            FileGroup.NumberedFile file,
            RelationshipsToImportLater.NodeMarker nodeMarker,
            CsvNodeAllColumnsReader.RowVisitor visitor,
            BooleanSupplier shouldStop)
            throws IOException;

    /**
     * Extension of {@link CsvAllColumnsReader.RowVisitor} that also receives the external node id of each row.
     * Exactly one call of ({@code visit(...)} or {@link #visitAnonymousNode}) fires per row, before any
     * {@code visitX(...)} method triggered by a non-id column and before {@link #endOfRow};
     * {@link #visitProperty} calls may precede it but only in the case where there's a named ID column.
     */
    interface RowVisitor extends CsvAllColumnsReader.RowVisitor {

        /**
         * Called per {@link org.neo4j.internal.batchimport.input.csv.Type#LABEL} column, plus once more before
         * {@link #endOfRow} for any additional labels declared on the file group (e.g.
         * {@code --nodes file1:Label1:Label2}). Calls are additive — labels accrue across them — and the reader
         * does not deduplicate, so implementers must collapse duplicates if needed.
         */
        void visitLabels(String[] labels);

        /**
         * Visits the row's external node id as a string (for {@link IdType#STRING}). Never {@code null}: a row
         * without an external id is delivered via {@link #visitAnonymousNode} instead.
         */
        void visit(String id, Group group);

        /** Visits the row's external node id as a long (for {@link IdType#INTEGER}). */
        void visit(long id, Group group);

        /**
         * Called instead of {@code visit(...)} for a row that declares no external id (an anonymous node). The row
         * still owns the internal node id the id-mapping pass reserved for it.
         *
         * @param group the group of the file's id columns, or {@code null} when the file has no id columns at all.
         */
        void visitAnonymousNode(Group group);
    }
}
