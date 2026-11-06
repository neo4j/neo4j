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

import org.neo4j.batchimport.api.input.Group;

public interface CsvRelationshipAllColumnsReader
        extends CsvAllColumnsReader<CsvRelationshipAllColumnsReader.RowVisitor> {

    /**
     * Extension of {@link CsvAllColumnsReader.RowVisitor} that also receives the node ids and relationship type
     * of each row. Which overload fires depends on the import's id type, mirroring
     * {@link CsvNodeAllColumnsReader.RowVisitor}. Node ids are never {@code null}: a relationship cannot be
     * anonymous, so a row with an empty start or end id is collected as a bad entry and aborted by the reader.
     */
    interface RowVisitor extends CsvAllColumnsReader.RowVisitor {
        /**
         * Visits the start node id of the row as a raw string.
         *
         * @param group the group the start node's id columns belong to.
         */
        void visitStartId(String startId, Group group);

        /**
         * Visits the start node id of the row as a long.
         *
         * @param group the group the start node's id columns belong to.
         */
        void visitStartId(long startId, Group group);

        /**
         * Visits the end node id of the row as a raw string.
         *
         * @param group the group the end node's id columns belong to.
         */
        void visitEndId(String endId, Group group);

        /**
         * Visits the end node id of the row as a long.
         *
         * @param group the group the end node's id columns belong to.
         */
        void visitEndId(long endId, Group group);

        /**
         * Visits the relationship type of the row.
         */
        void visitType(String type);

        /**
         * @return whether {@link #visitType(String)} has fired for the current row.
         */
        boolean hasVisitedTypeDuringCurrentRow();
    }
}
